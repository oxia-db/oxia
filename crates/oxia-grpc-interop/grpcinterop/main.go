// Copyright 2023-2026 The Oxia Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// Command grpcinterop runs grpc-go's interop test service, or one of grpc-go's interop test cases against a server,
// for the interop tests of the Rust gRPC layer (crates/oxia-grpc-interop). It is a module of its own, outside go.work:
// grpc-go's interop package needs a newer cloud.google.com/go than the workspace's modules resolve.
//
//	grpcinterop server [-cert_file F -key_file F]
//	grpcinterop client -addr HOST:PORT -case NAME [-ca_file F]
//
// The server listens on a port of 127.0.0.1 that the system picks, prints "port N" on a line, and serves until its
// standard input closes. The client runs one case and exits with 0 when it passes; a case that fails exits non-zero
// with grpc-go's message.
package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"os"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/interop"
	testgrpc "google.golang.org/grpc/interop/grpc_testing"
)

// The deadline of a case, longer than any case takes on a loaded machine.
const caseTimeout = 30 * time.Second

// The cases of the interop spec that need no compression, no auth of Google's and no load balancer.
var cases = map[string]func(ctx context.Context, cc *grpc.ClientConn){
	"empty_unary":  func(ctx context.Context, cc *grpc.ClientConn) { interop.DoEmptyUnaryCall(ctx, testClient(cc)) },
	"large_unary":  func(ctx context.Context, cc *grpc.ClientConn) { interop.DoLargeUnaryCall(ctx, testClient(cc)) },
	"ping_pong":    func(ctx context.Context, cc *grpc.ClientConn) { interop.DoPingPong(ctx, testClient(cc)) },
	"empty_stream": func(ctx context.Context, cc *grpc.ClientConn) { interop.DoEmptyStream(ctx, testClient(cc)) },
	"client_streaming": func(ctx context.Context, cc *grpc.ClientConn) {
		interop.DoClientStreaming(ctx, testClient(cc))
	},
	"server_streaming": func(ctx context.Context, cc *grpc.ClientConn) {
		interop.DoServerStreaming(ctx, testClient(cc))
	},
	"timeout_on_sleeping_server": func(ctx context.Context, cc *grpc.ClientConn) {
		interop.DoTimeoutOnSleepingServer(ctx, testClient(cc))
	},
	"cancel_after_begin": func(ctx context.Context, cc *grpc.ClientConn) {
		interop.DoCancelAfterBegin(ctx, testClient(cc))
	},
	"cancel_after_first_response": func(ctx context.Context, cc *grpc.ClientConn) {
		interop.DoCancelAfterFirstResponse(ctx, testClient(cc))
	},
	"status_code_and_message": func(ctx context.Context, cc *grpc.ClientConn) {
		interop.DoStatusCodeAndMessage(ctx, testClient(cc))
	},
	"special_status_message": func(ctx context.Context, cc *grpc.ClientConn) {
		interop.DoSpecialStatusMessage(ctx, testClient(cc))
	},
	"custom_metadata": func(ctx context.Context, cc *grpc.ClientConn) {
		interop.DoCustomMetadata(ctx, testClient(cc))
	},
	"unimplemented_method": func(ctx context.Context, cc *grpc.ClientConn) { interop.DoUnimplementedMethod(ctx, cc) },
	"unimplemented_service": func(ctx context.Context, cc *grpc.ClientConn) {
		interop.DoUnimplementedService(ctx, testgrpc.NewUnimplementedServiceClient(cc))
	},
}

func testClient(cc *grpc.ClientConn) testgrpc.TestServiceClient {
	return testgrpc.NewTestServiceClient(cc)
}

func main() {
	if len(os.Args) < 2 {
		log.Fatal("usage: grpcinterop server|client [flags]")
	}
	var err error
	switch os.Args[1] {
	case "server":
		err = runServer(os.Args[2:])
	case "client":
		err = runClient(os.Args[2:])
	default:
		err = fmt.Errorf("unknown mode %q", os.Args[1])
	}
	if err != nil {
		log.Fatal(err)
	}
}

func runServer(args []string) error {
	flags := flag.NewFlagSet("server", flag.ExitOnError)
	certFile := flags.String("cert_file", "", "the certificate of TLS, if any")
	keyFile := flags.String("key_file", "", "the private key of TLS, if any")
	if err := flags.Parse(args); err != nil {
		return err
	}
	var opts []grpc.ServerOption
	if *certFile != "" {
		creds, err := credentials.NewServerTLSFromFile(*certFile, *keyFile)
		if err != nil {
			return err
		}
		opts = append(opts, grpc.Creds(creds))
	}
	listener, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		return err
	}
	server := grpc.NewServer(opts...)
	testgrpc.RegisterTestServiceServer(server, interop.NewTestServer())
	go func() {
		// The parent closes the standard input, or exits
		_, _ = io.Copy(io.Discard, os.Stdin)
		server.Stop()
	}()
	fmt.Printf("port %d\n", listener.Addr().(*net.TCPAddr).Port)
	return server.Serve(listener)
}

func runClient(args []string) error {
	flags := flag.NewFlagSet("client", flag.ExitOnError)
	addr := flags.String("addr", "", "the address of the server, host:port")
	name := flags.String("case", "", "the case to run")
	caFile := flags.String("ca_file", "", "the authority of the server's certificate, for TLS")
	if err := flags.Parse(args); err != nil {
		return err
	}
	run, ok := cases[*name]
	if !ok {
		return fmt.Errorf("unknown case %q", *name)
	}
	creds := insecure.NewCredentials()
	if *caFile != "" {
		var err error
		if creds, err = credentials.NewClientTLSFromFile(*caFile, ""); err != nil {
			return err
		}
	}
	cc, err := grpc.NewClient(*addr, grpc.WithTransportCredentials(creds))
	if err != nil {
		return err
	}
	defer cc.Close()
	ctx, cancel := context.WithTimeout(context.Background(), caseTimeout)
	defer cancel()
	run(ctx, cc)
	return nil
}
