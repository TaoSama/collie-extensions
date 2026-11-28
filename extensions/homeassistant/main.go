package main

import (
	"context"
	"flag"
	"log"
	"os"
)

func main() {
	flag.Parse()
	if flag.NArg() != 0 {
		flag.Usage()
		os.Exit(2)
	}
	ctx := context.Background()
	p := newPeer(os.Stdout)
	a := newApp(ctx, p, log.Print)
	if err := p.serve(ctx, os.Stdin, a); err != nil {
		log.Print("协议输入输出失败")
		os.Exit(1)
	}
}
