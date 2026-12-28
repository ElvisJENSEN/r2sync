package main

import (
	"embed"
	"log"

	"github.com/wailsapp/wails/v2"
	"github.com/wailsapp/wails/v2/pkg/options"
	"github.com/wailsapp/wails/v2/pkg/options/assetserver"

	"syncfiles/internal/app"
)

//go:embed all:frontend/dist
var assets embed.FS

func main() {
	appInstance, err := app.NewApp()
	if err != nil {
		log.Fatalf("initialize r2sync app: %v", err)
	}

	err = wails.Run(&options.App{
		Title:     "R2 跨国文件中转同步",
		Width:     500,
		Height:    640,
		MinWidth:  440,
		MinHeight: 540,
		AssetServer: &assetserver.Options{
			Assets: assets,
		},
		BackgroundColour: options.NewRGB(248, 250, 252),
		OnStartup:        appInstance.Startup,
		OnShutdown:       appInstance.Shutdown,
		Bind: []interface{}{
			appInstance,
		},
	})
	if err != nil {
		log.Fatalf("run wails application: %v", err)
	}
}
