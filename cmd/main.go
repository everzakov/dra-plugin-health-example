package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io/ioutil"
	"os"
	"path"
	"slices"
	"sync"

	grpc "google.golang.org/grpc"
	resourceapi "k8s.io/api/resource/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/clientcmd"
	"k8s.io/dynamic-resource-allocation/kubeletplugin"
	"k8s.io/dynamic-resource-allocation/resourceslice"
	"k8s.io/klog/v2"
	drahealthv1alpha1 "k8s.io/kubelet/pkg/apis/dra-health/v1alpha1"
	"k8s.io/sample-controller/pkg/signals"
	"k8s.io/utils/ptr"
	cdispec "tags.cncf.io/container-device-interface/specs-go"
)

const (
	DRAPluginName        = "dra.example.com"
	DRADeviceName        = "dra-example-com"
	CDIDeviceName        = "example.com/device"
	DeviceNameAttribute  = "dra.example.com/name"
	DeviceCountAttribute = "dra.example.com/count"
	NodeNameEnvName      = "NODE_NAME"
	DeviceNumber         = 4
	CDIPath              = "/var/run/cdi"

	MountPath     = "/var/run/driver-mounts/"
	ContainerPath = "/opt/exampmle-dir"
)

type DeviceHealthEvent struct {
	DeviceName string
	PoolName   string
	Health     drahealthv1alpha1.HealthStatus
}

type draPlugin struct {
	sync.Mutex

	Context context.Context
	Cancel  context.CancelFunc
	Helper  *kubeletplugin.Helper

	PoolName string

	Devices map[types.UID][]string
	Events  chan DeviceHealthEvent

	drahealthv1alpha1.UnimplementedDRAResourceHealthServer
}

type Config struct {
	DevicePath    string `json:"devicePath"`
	HostPath      string `json:"hostPath"`
	ContainerPath string `json:"containerPath"`
}

func (d *draPlugin) getConfig(ctx context.Context, request string, claim *resourceapi.ResourceClaim) (Config, error) {
	resultConfig := Config{
		ContainerPath: ContainerPath,
	}
	for _, config := range claim.Spec.Devices.Config {
		if config.Opaque.Driver != DRAPluginName {
			continue
		}
		if len(config.Requests) == 0 || slices.Contains(config.Requests, request) {
			data := config.DeviceConfiguration.Opaque.Parameters.Raw
			fmt.Println(string(data))
			err := json.Unmarshal(data, &resultConfig)
			if err != nil {
				return Config{}, err
			}
		}
	}
	fmt.Println(resultConfig)
	return resultConfig, nil
}

func (d *draPlugin) PrepareResourceClaims(ctx context.Context, claims []*resourceapi.ResourceClaim) (result map[types.UID]kubeletplugin.PrepareResult, err error) {
	d.Lock()
	defer d.Unlock()

	result = make(map[types.UID]kubeletplugin.PrepareResult)

	var deviceHealth []DeviceHealthEvent

	var fileMode os.FileMode = 0o660

	for _, claim := range claims {
		var prepareResult kubeletplugin.PrepareResult
		for _, res := range claim.Status.Allocation.Devices.Results {
			if res.Driver != DRAPluginName {
				continue
			}
			request := res.Request
			config, err := d.getConfig(ctx, request, claim)
			if err != nil {
				prepareResult.Err = err
				break
			}
			deviceCDI := cdispec.Device{
				Name: res.Device,
				ContainerEdits: cdispec.ContainerEdits{
					Env: []string{
						"Check=True",
					},
				},
			}
			if len(config.DevicePath) > 0 {
				deviceCDI.ContainerEdits.DeviceNodes = append(deviceCDI.ContainerEdits.DeviceNodes,
					&cdispec.DeviceNode{
						Path:        config.DevicePath,
						HostPath:    config.HostPath,
						Type:        "c",
						Permissions: "rwm",
						FileMode:    ptr.To(fileMode),
					})
			} else {
				mountedDir, err := os.MkdirTemp(MountPath, res.Device)
				if err != nil {
					prepareResult.Err = err
					break
				}

				err = os.WriteFile(path.Join(mountedDir, "check.txt"), []byte("Hello, world\n"), 0660)
				if err != nil {
					prepareResult.Err = err
					break
				}

				deviceCDI.ContainerEdits.Mounts = append(deviceCDI.ContainerEdits.Mounts,
					&cdispec.Mount{

						HostPath:      mountedDir,
						ContainerPath: config.ContainerPath,
						Type:          "bind",
						Options: []string{
							"rw",
							"bind",
						},
					},
				)

			}
			spec := cdispec.Spec{
				Version: "1.0.0",
				Kind:    CDIDeviceName,
				Devices: []cdispec.Device{
					deviceCDI,
				},
			}
			data, err := json.Marshal(spec)
			if err != nil {
				prepareResult.Err = err
				break
			}

			err = ioutil.WriteFile(path.Join(CDIPath, fmt.Sprintf("%s.json", res.Device)), data, 0660)
			if err != nil {
				prepareResult.Err = err
				break
			}

			d.Devices[claim.UID] = append(d.Devices[claim.UID], res.Device)
			prepareResult.Devices = append(prepareResult.Devices, kubeletplugin.Device{
				Requests: []string{
					res.Request,
				},
				PoolName:     res.Pool,
				DeviceName:   res.Device,
				CDIDeviceIDs: []string{fmt.Sprintf("%s=%s", CDIDeviceName, res.Device)},
			})
			deviceHealth = append(deviceHealth, DeviceHealthEvent{
				DeviceName: res.Device,
				PoolName:   d.PoolName,
				Health:     drahealthv1alpha1.HealthStatus_HEALTHY,
			})
		}
		if prepareResult.Err != nil {
			prepareResult.Devices = nil
		}
		result[claim.UID] = prepareResult
	}

	for _, status := range deviceHealth {
		d.Events <- status
	}

	return
}

func (d *draPlugin) UnprepareResourceClaims(ctx context.Context, claims []kubeletplugin.NamespacedObject) (result map[types.UID]error, err error) {
	d.Lock()
	defer d.Unlock()

	result = make(map[types.UID]error)
	var deviceHealth []DeviceHealthEvent
	for _, claim := range claims {
		for _, device := range d.Devices[claim.UID] {
			deviceHealth = append(deviceHealth, DeviceHealthEvent{
				DeviceName: device,
				PoolName:   d.PoolName,
				Health:     drahealthv1alpha1.HealthStatus_UNHEALTHY,
			})
		}
		delete(d.Devices, claim.UID)
		result[claim.UID] = nil
	}
	for _, status := range deviceHealth {
		d.Events <- status
	}
	return
}

func (d *draPlugin) NodeWatchResources(req *drahealthv1alpha1.NodeWatchResourcesRequest, stream grpc.ServerStreamingServer[drahealthv1alpha1.NodeWatchResourcesResponse]) error {
	klog.InfoS("NodeWatchResources is called")

loop:
	for {
		select {
		case event, ok := <-d.Events:
			if !ok {
				break loop
			}
			var response drahealthv1alpha1.NodeWatchResourcesResponse
			response.Devices = append(response.Devices, &drahealthv1alpha1.DeviceHealth{
				Device: &drahealthv1alpha1.DeviceIdentifier{
					PoolName:   event.PoolName,
					DeviceName: event.DeviceName,
				},
				Health: event.Health,
			})
			if err := stream.Send(&response); err != nil {
				klog.ErrorS(err, "can not send message", "deviceName", event.DeviceName, "poolName", event.PoolName, "status", event.Health)
			}
		case <-d.Context.Done():
			break loop
		}

	}

	klog.InfoS("NodeWatchResources is ended")
	return nil
}

func (d *draPlugin) HandleError(ctx context.Context, err error, msg string) {
	klog.ErrorS(err, msg, "function", "HandleError", "isRecoverable", errors.Is(err, kubeletplugin.ErrRecoverable))
	if !errors.Is(err, kubeletplugin.ErrRecoverable) {
		d.Cancel()
	}
}

func NewPlugin(ctx context.Context, kubeClient kubernetes.Interface, nodeName string) (*draPlugin, error) {
	ctx, cancel := context.WithCancel(ctx)

	plugin := &draPlugin{
		Context: ctx,
		Cancel:  cancel,

		Devices: make(map[types.UID][]string),
		Events:  make(chan DeviceHealthEvent, 100),

		PoolName: fmt.Sprintf("%s.%s", nodeName, DRAPluginName),
	}

	helper, err := kubeletplugin.Start(
		ctx,
		plugin,
		kubeletplugin.KubeClient(kubeClient),
		kubeletplugin.NodeName(nodeName),
		kubeletplugin.DriverName(DRAPluginName),
		kubeletplugin.RegistrarDirectoryPath(kubeletplugin.KubeletRegistryDir),
		kubeletplugin.PluginDataDirectoryPath(kubeletplugin.KubeletPluginsDir),
	)
	if err != nil {
		klog.ErrorS(err, "Can not start new plugin")
		return nil, err
	}
	plugin.Helper = helper
	return plugin, nil
}

func PublishResources(ctx context.Context, plugin *draPlugin, deviceNumber int, nodeName string) error {
	var devices []resourceapi.Device
	for i := 0; i < deviceNumber; i++ {
		deviceName := fmt.Sprintf("dev%d-%s", i, DRADeviceName)
		deviceCount := 1
		val := *resource.NewQuantity(int64(deviceCount), resource.DecimalSI)
		devices = append(devices, resourceapi.Device{
			Name: deviceName,
			Attributes: map[resourceapi.QualifiedName]resourceapi.DeviceAttribute{
				DeviceNameAttribute: resourceapi.DeviceAttribute{
					StringValue: ptr.To(deviceName),
				},
			},
			Capacity: map[resourceapi.QualifiedName]resourceapi.DeviceCapacity{
				DeviceCountAttribute: resourceapi.DeviceCapacity{
					Value: val,
				},
			},
		})
	}
	klog.Info(devices)
	resources := resourceslice.DriverResources{
		Pools: map[string]resourceslice.Pool{
			plugin.PoolName: {
				Generation: 1,
				Slices: []resourceslice.Slice{
					{
						Devices: devices,
					},
				},
			},
		},
	}
	err := plugin.Helper.PublishResources(ctx, resources)
	if err != nil {
		return err
	}
	return nil
}

func main() {
	klog.InitFlags(nil)
	flag.Parse()

	ctx := signals.SetupSignalHandler()
	cfg, err := clientcmd.BuildConfigFromFlags("", "")
	if err != nil {
		klog.Fatal(err, "Error building kubeconfig")
	}

	kubeClient, err := kubernetes.NewForConfig(cfg)
	if err != nil {
		klog.Fatal(err, "Error building kubernetes clientset")
	}

	nodeName := os.Getenv(NodeNameEnvName)
	if nodeName == "" {
		klog.Fatal("can not get node name")
	}

	plugin, err := NewPlugin(ctx, kubeClient, nodeName)
	if err != nil {
		klog.Fatal(err, "Can not create new plugin")
	}
	err = PublishResources(ctx, plugin, DeviceNumber, nodeName)
	if err != nil {
		klog.Fatal(err, "Can not publish resources")
	}
	<-ctx.Done()
}
