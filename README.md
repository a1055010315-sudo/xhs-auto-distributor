# 小红书素材分发

通过 LocalSend 将整理好的小红书图片、视频与文案分发到已配置的手机。Skill 标识 `xhs-auto-distributor`，当前发布保持本机 0.1.0+codex.20260826164004 的六个原文件。

## 安装与使用

将本仓库链接交给 Codex，明确要求安装 `plugins/xhs-auto-distributor/` 插件。仓库的 `.agents/plugins/marketplace.json` 提供安装入口。完整插件必须包含根目录 `scripts/` 与 `skills/`，不能只复制 SKILL.md。

首次在新电脑使用时，按当前设备实际配置手机槽位、LocalSend 与作品目录。仓库不包含手机地址、配对记录、个人配置、文案或成品素材。

```text
使用小红书素材分发 Skill，扫描我指定的作品目录，只生成分配预览，先不要发送。
```

用户确认具体批次后，再按 Skill 执行发送、核验交付或重试。流程与使用限制见 [SKILL.md](plugins/xhs-auto-distributor/skills/xhs-auto-distributor/SKILL.md)。
