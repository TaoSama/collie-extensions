# Collie 扩展市场

| 扩展 | 功能 |
| --- | --- |
| [Home Assistant](extensions/homeassistant/README.md) | 白名单设备、能耗指标与确认控制 |
| [GitHub](extensions/github/README.md) | 收件箱的 Review 请求、指派、CI 失败和通知 |
| [飞书机器人](extensions/lark-bot/README.md) | 自建应用机器人的消息收发与私聊确认卡 |

## 自建扩展市场

市场是一个 GitHub 仓库，可以设为私有。根目录的 `collie-marketplace.json` 列出可安装的扩展，每个扩展都需要一份 `collie-extension.json` 清单。下面是直接从仓库目录安装的结构示例。

```text
collie-marketplace.json
extensions/
  notes/
    collie-extension.json
    bin/
      run
```

```json
{
  "name": "团队扩展",
  "extensions": [
    {
      "id": "notes",
      "version": "1.0.0",
      "name": "笔记搜索",
      "description": "搜索团队笔记",
      "path": "extensions/notes"
    }
  ]
}
```

- **从目录安装**。用 `path` 指定扩展包目录相对于仓库根目录的路径，该目录直接包含清单及运行所需的文件。适合脚本或声明式扩展。
- **从 Release 安装**。把编译产物打成 `.tar.gz` 并上传到同一个仓库的 GitHub Release。压缩包根目录直接放清单和运行文件。索引条目用 `package` 替代 `path`，其中 `url` 写成 `release:<tag>/<文件名>`，`sha256` 是压缩包的 SHA-256，`size` 是字节数。可参照 [本仓的索引](collie-marketplace.json) 和下方的打包流程。

索引和清单中的 `id`、`version` 必须一致。修改已发布的扩展时递增版本。清单字段、运行命令与协议见 [Collie 扩展规范](https://github.com/TaoSama/collie/blob/main/extensions/README.md)。

推送索引及目录或发布附件后，在 Collie 打开「自动化 → 接入 → 扩展市场 → 添加市场」，填 `owner/name`、分支或标签。私有仓库还需要只授权该仓库、权限为 `Contents: Read-only` 的 GitHub 细粒度个人访问 Token。点「添加或更新」后，市场卡片会列出索引里的扩展。

## 开发和本地打包

需要 Go 1.24.13 或更高版本和 Python 3.9 或更高版本。

```sh
(cd extensions/lark-bot && go build ./... && go vet ./... && go test -race -count=1 ./...)
(cd extensions/homeassistant && go build ./... && go vet ./... && go test -race -count=1 ./...)
(cd extensions/github && go build ./... && go vet ./... && go test -race -count=1 ./...)
python3 scripts/package.py --output dist
(cd dist && sha256sum -c ./*.sha256)
```

包内包含 Linux amd64 和 macOS arm64 程序、扩展清单、图标和许可证。脚本生成压缩包、SHA-256 校验文件和市场索引。可重复指定 `--extension` 构建本次发布的扩展，保留其他扩展的索引条目。根目录的 `collie-marketplace.json` 记录已发布包的文件名、大小和 SHA-256。

## 发布扩展

1. 递增本次发布扩展的清单版本，提交并推送源码。从这个固定提交构建本次发布的包，记录完整提交 SHA，并用 `sha256sum -c` 校验生成的附件。
2. 按生成索引中的标签和文件名发布每个扩展的 Release。把固定的源码提交 SHA 传给 `gh release create --target`，并随 Release 上传压缩包和对应的 `.sha256` 文件。
3. 在已同步主干的发布工作树执行 `python3 scripts/update_market.py --index dist/collie-marketplace.json --repo OWNER/REPO --extension EXT_ID`。为本次发布的每个扩展指定一次 `--extension`，脚本核对这些条目的清单版本和已发布附件的文件名、大小及 SHA-256。全部通过后，将这些条目合并到工作树的根目录索引，再提交并推送索引。

开发检查可用 `python3 -m unittest discover -s scripts` 运行发版脚本的回归测试。

本地试用时，将压缩包解到运行 Collie 的电脑上的 `COLLIE_HOME/ext/<扩展ID>/pkg/<版本>/`，让清单直接位于该目录内。在 Collie「接入」中打开扩展后参照配置说明进行配对。
