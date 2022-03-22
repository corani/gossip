#!/bin/bash 

mkdir -p bin 

go build -o bin/router cmd/router/* 
go build -o bin/instance cmd/instance/*
