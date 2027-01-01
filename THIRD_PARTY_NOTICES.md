# Third-Party Notices

This distribution of Vellux includes third-party open-source components in addition to Apache-2.0 code derived from OpenAI Codex.

---

## Ratatui (MIT License)

Derived code in `codex-rs/tui/src/custom_terminal.rs`:

```text
The MIT License (MIT)
Copyright (c) 2016-2022 Florian Dehau
Copyright (c) 2023-2025 The Ratatui Developers

Permission is hereby granted, free of charge, to any person obtaining a copy
of this software and associated documentation files (the "Software"), to deal
in the Software without restriction, including without limitation the rights
to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
copies of the Software, and to permit persons to whom the Software is
furnished to do so, subject to the following conditions:

The above copyright notice and this permission notice shall be included in all
copies or substantial portions of the Software.

THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
SOFTWARE.
```

---

## WezTerm (MIT License)

Derived Windows PTY code in `codex-rs/utils/pty/src/win/mod.rs` (see also `third_party/wezterm/LICENSE`):

```text
MIT License

Copyright (c) 2018-Present Wez Furlong

Permission is hereby granted, free of charge, to any person obtaining a copy
of this software and associated documentation files (the "Software"), to deal
in the Software without restriction, including without limitation the rights
to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
copies of the Software, and to permit persons to whom the Software is
furnished to do so, subject to the following conditions:

The above copyright notice and this permission notice shall be included in all
copies or substantial portions of the Software.

THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
SOFTWARE.
```

---

## bubblewrap (LGPL-2.0-or-later, Linux release archives)

Linux release archives bundle `codex-resources/bwrap`, built from `codex-rs/vendor/bubblewrap/` and `codex-rs/bwrap/`.

- **License**: GNU Library General Public License v2.0 or later (`LGPL-2.0-or-later`).
- **Full license text**: Included in Linux release archives at `licenses/bubblewrap-LGPL-2.0.txt` and in the source repository at `codex-rs/vendor/bubblewrap/COPYING`.
- **Corresponding source**: Available in this repository and each GitHub Release source archive under `codex-rs/vendor/bubblewrap/` and `codex-rs/bwrap/` (https://github.com/SomeoneKong/vellux).

---

## V8 and ICU (`codex-code-mode-host`)

Release archives include `codex-code-mode-host`, which statically links the V8 JavaScript engine (`rusty_v8` / V8, BSD-3-Clause) and ICU (Unicode License v3) via verified prebuilt artifacts described in `third_party/v8/README.md`.

