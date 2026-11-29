# GitHub 待处理

在 Collie 的扩展市场安装 GitHub，在「自动化 → 接入 → GitHub」开启，然后从「自动化 → 收件箱 → GitHub」打开事项。此版本需要支持 `inbox_items` 的 Collie hub，以及同一系统账号下已登录的 GitHub CLI（`gh`）。

## 连接账号

扩展在 hub 上使用运行 Collie 的系统账号的 `gh` 登录。在 hub 终端执行 `gh auth login --hostname github.com --web`，按提示输入设备码。已有令牌也可以通过标准输入交给 `gh auth login --hostname github.com --with-token`。登录后回 Collie 点「用 hub 上的 gh 登录」。同步需要读取通知、仓库及 PR 检查的权限。发表评论还需要该仓库的评论权限。

## 分类与同步

- 每 5 分钟从 hub 同步 GitHub 通知和本人开放中的 PR。默认 Review 请求、指派、直接提及和本人 PR 的失败检查归入「需要我」。`train/*` 分支的检查失败略过。
- 「GitHub 设置」可以调整仓库范围及分类。同步失败时继续显示最近一次成功结果。
- 「已处理」和撤销保存在扩展数据目录。事项有新版本时会回到原分区。只有点「评论」并确认才向 GitHub 发评论。选「发给 Collie」会把事项上下文发送到 Collie 主对话。

```sh
go vet ./...
go test -race -count=1 ./...
```
