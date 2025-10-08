FROM docker.io/ubuntu:22.04

COPY ./dra-plugin /usr/bin/dra-plugin

CMD dra-plugin