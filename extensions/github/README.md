# GitHub 待处理

在 Collie 的扩展市场安装 GitHub，在「自动化 → 接入 → GitHub」开启，然后从「自动化 → 收件箱 → GitHub」打开事项。此版本需要支持 `inbox_items` 的 Collie hub，以及同一系统账号下已登录的 GitHub CLI（`gh`）。

## 连接账号

扩展在 hub 上使用运行 Collie 的系统账号的 `gh` 登录。在 hub 终端执行 `gh auth login --hostname github.com --web`，按提示输入设备码。已有令牌也可以通过标准输入交给 `gh auth login --hostname github.com --with-token`。登录后回 Collie 点「用 hub 上的 gh 登录」。同步需要读取通知、仓库及 PR 检查的权限。发表评论还需要该仓库的评论权限。

## 分类与同步

- 每 5 分钟从 hub 同步 GitHub 通知和本人开放中的 PR。默认 Review 请求、指派、直接提及和本人 PR 的失败检查归入「需要我」。`train/*` 分支的检查失败略过。
- 「GitHub 设置」可以调整仓库范围及分类。同步失败时继续显示最近一次成功结果。
- 仓库范围也用于筛选收件箱通知。`owner/*` 可以用于收件箱筛选。
- 打开事项详情、点「标为已读」或「全部已读」可按当前版本保存 Collie 已读。单条快捷操作可以在 5 秒内撤销。
- 在「接入 → GitHub」开启「在 Collie 里读过的同步为 GitHub 已读」后，有未读来源通知的事项也会同步到 GitHub。开关默认关闭，回写需要 `notifications` 权限。
- 「已处理」和撤销保存在扩展数据目录。事项有新版本时会回到原分区。只有点「评论」并确认才向 GitHub 发评论。选「发给 Collie」会把事项上下文发送到 Collie 主对话。

## 自动投递到 Router

在「接入 → GitHub」逐个填写 `owner/name`，再勾选「请你 Review 的 PR」或「这些仓库的新 Issue」。支持 `managed_webhook` 的 Collie Hub 会通过启动参数 `--url` 提供公网 HTTPS 地址。扩展用 hub 的 `gh` 为各仓库管理 webhook，地址和签名密钥均自动配置。`owner/*` 不创建仓库 hook，扩展状态会说明原因。

GitHub 会推送启用后的新 Issue，以及请求登录账号本人或其团队评审的 PR。Hub 验证 GitHub 签名后将新 Issue 加入 GitHub 收件箱，并将事件投递到 `github:owner/name#编号`，来源为 `webhook:github`，默认是 `candidate`。标签、后续提交等更新无需逐条进入 Router。

仓库 hook 需要仓库管理权限。缺少 OAuth 权限时，在 hub 运行 `gh auth refresh -h github.com -s admin:repo_hook`。团队评审过滤还需要 GitHub 账号可读团队成员身份（OAuth `read:org`），团队不可读时可能漏收团队评审。取消选项会更新订阅，取消两项或移除仓库会尝试删除扩展管理的 hook。停用或卸载会使旧签名失效，并在「接入」列出未确认清理的仓库及手动删除命令。

扩展启动、保存有变更的 GitHub 设置或检测到登录账号切换时会对账 webhook。平时每小时检查一次，失败后 5 分钟重试。更换 Hub 的登录令牌会轮换托管 hook 的地址及签名，扩展会在下一次对账时更新仓库配置。GitHub 不会自动重投切换期间失败的事件。公开仓库启用新 Issue 投递后，任何有权限开 Issue 的人都可以触发 `candidate`。

从 0.1.1 升级会清除旧版轮询缓存和待投递事件，收件箱通知、已处理标记及 `{review,new_issues,repos}` 设置继续使用。托管路径以 GitHub 的新投递为准，旧 Webhook 密钥字段不再使用。

```sh
go vet ./...
go test -race -count=1 ./...
```
