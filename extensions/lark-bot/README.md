# 飞书机器人

扩展接收自建应用机器人的私聊与群提及消息，通过飞书 OpenAPI 原路回复。具备 `decision_respond` 能力的 Collie 可以在绑定私聊中发送确认卡，由宿主核对当前决策并处理选项。群消息仅在宿主协商 `decision_respond` 后启用，以确保宿主同时具备群会话授权和主人绑定策略。

## 配置

### 扫码创建应用

1. 在 Collie「接入」打开飞书机器人。保持登录方式为「扫码创建应用」，App ID 留空。
2. 点击登录，使用飞书扫二维码，或在当前手机打开创建链接，按飞书页面提示确认。租户的应用创建权限和审批规则仍然适用。扫码时若识别为 Lark 租户，向导会回退到手填。
3. Collie 收到应用凭证后会尝试建立长连接。若机器人收不到配对消息，在飞书开放平台检查机器人能力、应用发布状态和下文的长连接订阅。
4. 用要绑定的账号在机器人私聊中发送向导显示的配对消息，再将同一验证码填入 Collie。验证码十分钟有效。绑定成功后，可在「收件箱」逐个打开需要处理的会话。

### 使用已有应用

在扩展设置选择「手填应用凭证」并保存。也可直接填写已有应用的 App ID，然后在登录向导输入 App Secret。App ID 留空时，手填向导会先询问 App ID。

应用需要开启机器人能力，授予 `im:message.p2p_msg:readonly`、`im:message.group_at_msg:readonly` 和 `im:message:send_as_bot`。私聊发送附件还需要 `im:resource` 或 `im:resource:upload`。将事件 `im.message.receive_v1` 和回调 `card.action.trigger` 分别配置为长连接接收，并发布应用。若后台提示连接尚未就绪，先用登录向导验证凭证，连接建立后再保存订阅。

更换应用或主人时重新配对，保存成功后启用新绑定。私聊只接受绑定主人，群请求还需真实提及机器人，并由宿主检查会话授权和专属 worker。

凭证和绑定由运行机器上的 Collie 凭证接口保存。状态中的长连接信息表明连接阶段。可用范围、事件订阅和卡片回调配置通过实际收发验证。

## 消息与恢复

- 支持文本消息和真实群话题路由。其它入站类型显示提示。出站支持 Markdown 和下载链接。超出卡片限制时使用纯文本，过长文本按平台大小限制拆分，单次请求最多 1 MiB。
- 绑定私聊支持内联图片和文件。飞书图片上限为 10 MB，超过图片上限或格式不支持时按文件上传。飞书文件上限为 30 MB，超过该大小请改用下载链接。Collie 对超过 40 MiB 的文件自动生成下载链接，30 MB 到 40 MiB 的文件需手动提供链接。
- 入站先写本地队列，再应答飞书，收到 Collie 应答后清理队列。原始时间戳由宿主用于判断消息是否过旧。进程重启保留去重索引，配对代次变更后舍弃旧待投递消息。
- 同一发送标识保留已发送回执。飞书结果不明时会标记状态并停止自动重发。对于已拆分的回复，重试从上次确认成功的分片之后继续。
- 确认卡只接受原私聊中绑定主人对原卡的点击。扩展验证点击值并持久化，再由 Collie 确认选项。应用权限需要允许机器人更新自己发送的卡片。异步更新未能送达时，可在原卡再次点击查看回执，或在 Collie 查看处理结果。

## 测试

```sh
go build ./...
go vet ./...
go test -race -count=1 ./...
```

测试使用本地协议和飞书接口 fixture。发布前需用测试租户确认长连接订阅、主人私聊、群提及、确认卡回调及异步更新，包含重启和重新配对场景。

- [飞书接收消息](https://open.feishu.cn/document/server-docs/im-v1/message/events/receive)
- [飞书发送消息](https://open.feishu.cn/document/server-docs/im-v1/message/create)
- [飞书卡片回调](https://open.feishu.cn/document/uAjLw4CM/ukzMukzMukzM/feishu-cards/handle-card-callbacks)
- [飞书图片上传](https://open.feishu.cn/document/server-docs/im-v1/image/create)
- [飞书文件上传](https://open.feishu.cn/document/server-docs/im-v1/file/create)
