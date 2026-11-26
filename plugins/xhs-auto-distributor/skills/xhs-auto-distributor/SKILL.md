---
name: xhs-auto-distributor
description: Automatically scan, plan, and distribute Xiaohongshu image or video packages and copy-ready text to configured iPhones through LocalSend. Use for setting up device slots, previewing distribution, sending a confirmed batch, checking delivery state, retrying failures, or releasing completed slots. Do not use for publishing to Xiaohongshu or controlling iPhones.
---

# 小红书自动分发

Use the deterministic CLI at `../../scripts/xhs_distributor.py`; do not reimplement its protocol or state changes with ad-hoc shell commands.

## Boundaries

- The plugin sends only to LocalSend receivers on the user's local network. It never publishes to Xiaohongshu, handles accounts, unlocks phones, or bypasses platform controls.
- Treat `dispatch`, retrying a failed delivery, completing a slot, and releasing a slot as state-changing operations. Preview first and obtain explicit user confirmation immediately before sending files to phones.
- Never infer that a LocalSend delivery was published. Mark a slot complete only after the user says the post was published.
- Release a failed or delivered slot only after the user confirms the work was not published; releasing permits later reassignment.
- Keep the stable sender fingerprint in the config. Replacing it breaks the receiver's favorite-device pairing.
- Do not change LocalSend, iPhone, router, firewall, photo, or iCloud settings without separate authorization.

## Workflow

1. Locate the configuration. Default to `~/.config/xhs-auto-distributor/config.json`; accept a user-supplied path.
2. If configuration does not exist, read [首次配置与手机配对](references/operation.md), explain the one-time setup, and run `init` only after the user names the works directory.
3. Run `doctor` before first use or after network/configuration failures.
4. Run `plan` and present the exact work-to-device assignments, waiting works, busy slots, and validation errors. Planning is read-only.
5. Ask the user to confirm the displayed batch. State that the action will transmit the listed media and text to the listed iPhones.
6. Only after confirmation, run `dispatch --confirm`. Do not add the confirmation flag speculatively.
7. Report delivered, offline, rejected, busy, and failed items separately. Delivery means LocalSend received the package, not that Xiaohongshu published it.
8. Use `status` for later checks. Use `complete --device <alias>` only after publication confirmation. Use `release --device <alias> --confirm-not-published` only after the required non-publication confirmation.

## Package rules

The works directory is `<works>/<business>/<work-id>/`.

- Media: `.jpg`, `.jpeg`, `.png`, `.webp`, `.heic`, `.heif`, `.mp4`, `.mov`, or `.m4v`, sorted naturally by filename.
- Preferred text: `文案.txt`.
- Compatible legacy text: `标题.txt` plus `正文和话题.txt`; the sender joins non-empty parts with a blank line.
- A work must contain at least one supported media file and one valid text form.
- Each enabled device slot belongs to one business. A slot holds at most one active work until completed or explicitly released.

## Commands

Use Python 3 and quote paths:

```bash
python3 ../../scripts/xhs_distributor.py --config <config> init --workspace <works>
python3 ../../scripts/xhs_distributor.py --config <config> device add --alias <alias> --business <business>
python3 ../../scripts/xhs_distributor.py --config <config> discover
python3 ../../scripts/xhs_distributor.py --config <config> doctor
python3 ../../scripts/xhs_distributor.py --config <config> plan
python3 ../../scripts/xhs_distributor.py --config <config> dispatch --confirm
python3 ../../scripts/xhs_distributor.py --config <config> status
```

For first-time receiver setup, discovery failures, HTTPS limitations, photo ordering, or iCloud photo risks, read [首次配置与手机配对](references/operation.md).
