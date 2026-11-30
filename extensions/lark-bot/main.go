package main

import (
	"context"
	"flag"
	"log"
	"os"
)

func logFailure(category string) { log.Print(category) }

func main() {
	flag.Parse()
	if flag.NArg() != 0 {
		log.Print("用法: lark-bot")
		os.Exit(2)
	}
	// The SDK dispatcher constructor writes its startup line to os.Stdout.
	protocolOut := os.Stdout
	os.Stdout = os.Stderr
	peer := newWire(protocolOut)
	bot := newBotManager(peer, sdkFactory{})
	err := peer.serve(context.Background(), os.Stdin, bot.handle)
	bot.close()
	if err != nil {
		logFailure("协议输入读取失败")
		os.Exit(1)
	}
}
