# Home Assistant

在 Collie 工作台查看设备状态、能耗和数值传感器。设备与指标均由配置白名单指定。扩展默认关闭，工作台视图固定标记为敏感。

## 安装与登录

1. 将发布包解到 `COLLIE_HOME/ext/homeassistant/pkg/<版本>/`，用清单中的 `version` 替换 `<版本>`，使 `collie-extension.json` 位于该目录。包提供 Linux amd64 和 macOS arm64 程序。
2. 在 Collie「接入」启用 Home Assistant，选择可以访问实例的运行节点，填写 `base_url`。同机默认使用 `http://127.0.0.1:8123`。其他目标使用受信任证书的 HTTPS，地址仅填写源。
3. 在 Home Assistant 用户资料页创建长期访问令牌，建议使用专用的非管理员账号。通过「接入」的登录提示录入。运行节点校验后保存在 Collie 的节点端凭证文件中。更改地址后需重新授权。
4. 在工作台「从扩展添加」选择 Home Assistant。给 Agent 的共享档由工作台设置控制，默认「不给」。需要只读时，将设备的 `control` 留空。

## 白名单配置

以下每个字段在「接入」中接受一个 JSON 数组。将示例替换为自己的别名和实体。省略的布尔项默认为 `false`。

| 字段 | 示例 |
| --- | --- |
| `rooms` | `[{"id":"area-a","label":"区域 A"}]` |
| `entities` | `[{"id":"light.example","label":"示例灯","room":"area-a","favorite":true,"control":true}]` |
| `scenes` | `[{"label":"关闭示例灯","effects":[{"entity":"light.example","state":"off"}]}]` |
| `energy_sensors` | `[{"id":"sensor.example_energy","label":"用电合计","unit":"kWh","share":true,"snapshot":true,"trend":true}]` |

- 设备按房间分区，常用设备也显示在常用区。View v1 通过固定分区呈现房间。收藏重复行计入 80 行上限。
- 只允许为已审查的灯光和开关显式配置 `control`。给插座开启控制前，请确认其连接的负载。场景由最多八个获准设备的明确开关目标组成。确认页列出本次影响，扩展通过 Home Assistant 的 `scene.apply` 提交同一份目标清单。
- 浏览器确认绑定当前设备状态，扩展执行前重新读取并比对，再按操作 ID 去重。Home Assistant 的 REST 服务没有原子状态前置条件，其他客户端仍可能在校验与执行之间改变状态。结果以读回值为准，结果不确定时先检查状态。
- 分别为交互式摘要设置 `share`，为希望保留的汇总或能耗指标设置 `snapshot`。快照只保存启用的数值指标及原始更新时间。选择公开给工作台读者或 Agent 的别名时，避免填写地址、账号等信息。
- 趋势来自扩展进程采集的最近 32 个数值变化。重启后重新采集。工具栏显示同步状态，各指标显示自己的数据时间。

REST 请求和实时连接由所选运行节点发起。一次状态同步只保留白名单实体。令牌退出登录后从节点凭证文件删除。安装要求 Collie 支持工作台扩展视图协议 v1。
