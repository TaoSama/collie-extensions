# Collie 扩展市场

| 扩展 | 功能 |
| --- | --- |
| [Home Assistant](extensions/homeassistant/README.md) | 白名单设备、能耗指标与确认控制 |
| [GitHub](extensions/github/README.md) | 收件箱的 Review 请求、指派、CI 失败和通知 |
| [飞书机器人](extensions/lark-bot/README.md) | 自建应用机器人的消息收发与私聊确认卡 |

## 开发和本地打包

需要 Go 1.24.13 或更高版本和 Python 3.9 或更高版本。

```sh
(cd extensions/lark-bot && go build ./... && go vet ./... && go test -race -count=1 ./...)
(cd extensions/homeassistant && go build ./... && go vet ./... && go test -race -count=1 ./...)
(cd extensions/github && go build ./... && go vet ./... && go test -race -count=1 ./...)
python3 scripts/package.py --output dist
(cd dist && sha256sum -c ./*.sha256)
```

包内包含 Linux amd64 和 macOS arm64 程序、扩展清单、图标和许可证。脚本生成压缩包、SHA-256 校验文件和市场索引。可用 `--extension homeassistant` 单独构建一个扩展并保留其他扩展的索引条目。根目录的 `collie-marketplace.json` 记录待发布包的文件名、大小和 SHA-256。发布时先核对实际包与索引，再把包作为对应 Release 的附件。已发布版本使用固定校验值，更新时递增清单版本并重新生成索引。

本地试用时，将压缩包解到运行 Collie 的电脑上的 `COLLIE_HOME/ext/<扩展ID>/pkg/<版本>/`，让清单直接位于该目录内。在 Collie「接入」中打开扩展后参照配置说明进行配对。
