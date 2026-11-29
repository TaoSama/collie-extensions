# GitHub 待处理

在 Collie 的扩展市场安装 GitHub，在「自动化 → 接入 → GitHub」开启，然后从「自动化 → 收件箱 → GitHub」打开事项。此版本需要支持 `inbox_items` 的 Collie hub，以及同一系统账号下已登录的 GitHub CLI（`gh`）。

## 连接账号

扩展在 hub 上使用运行 Collie 的系统账号的 `gh` 登录。在 hub 终端执行 `gh auth login --hostname github.com --web`，按提示输入设备码。已有令牌也可以通过标准输入交给 `gh auth login --hostname github.com --with-token`。登录后回 Collie 点「用 hub 上的 gh 登录」。同步需要读取通知、仓库及 PR 检查的权限。发表评论还需要该仓库的评论权限。

## 分类与同步

- 每 5 分钟从 hub 同步 GitHub 通知和本人开放中的 PR。默认 Review 请求、指派、直接提及和本人 PR 的失败检查归入「需要我」。`train/*` 分支的检查失败略过。
- 「GitHub 设置」可以调整仓库范围及分类。同步失败时继续显示最近一次成功结果。
- 在「接入 → GitHub」的扩展设置中开启「这些仓库的新 Issue」，并在仓库范围中逐个填写 `owner/name`。仓库范围也用于筛选通知。启用后，每次同步读取这些仓库最近 30 天创建的 Issue，包括自己创建和创建后已关闭的 Issue。单仓读取失败会在状态里提示，有缓存时继续展示该仓库最近同步到的 Issue，其余仓库继续更新。
- 「已处理」和撤销保存在扩展数据目录。事项有新版本时会回到原分区。只有点「评论」并确认才向 GitHub 发评论。选「发给 Collie」会把事项上下文发送到 Collie 主对话。

## 自动投递到 Router

在 Collie 的 Webhook 设置中复制 GitHub Webhook URL，粘贴到扩展设置的「Router GitHub Webhook」密钥字段。远程地址使用 HTTPS。开启「请你 Review 的 PR」可投递最近 30 天内仍请求登录账号评审的 PR，开启「这些仓库的新 Issue」可投递启用后的新建 Issue。

每个事项投递到 `github:owner/name#编号`，带有仓库、编号、标题、作者和链接。来源为 `webhook:github`，默认投递为 `candidate`。使用默认策略时，在 Router 的规则或记忆中明确允许处理相应仓库和事件类型，Router 才会自动执行。扩展在本地保存待投递事件，同步时重试连接或配置故障。收到 400 或 422 的事件会从队列移除并在状态中提示。Issue 用仓库和编号去重，评审用 GitHub 的评审请求记录去重。Hub 已接收、扩展尚未保存回执时，重试由 Hub 在其近期 Trigger 窗口内去重。

```sh
go vet ./...
go test -race -count=1 ./...
```
