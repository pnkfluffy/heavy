# Third-party icons in page.html

The status icons use a 24 × 24 grid, round caps, and the page colours. This page adapts the sources below with redrawn shapes and CSS motion. The Feather and Line MD notices also cover earlier versions.

| State | Icon | Adapted from | Author | License | What was changed |
|---|---|---|---|---|---|
| `culprit` | Finding culprit (showcase X1): brackets close in on four commits by halves; the one left lights up | none: drawn for this page (showcase /icons/) | - | - | - |
| `running` | Running (U1): a hammer lifts and strikes; sparks on the hit | none: drawn for this page (showcase /icons/) | - | - | - |
| `slow` | Slow: an amber clock whose hands race (minute hand 4.8 s per turn, hour hand 19.2 s; 1/4 speed) | Lucide `clock` https://lucide.dev/icons/clock | Lucide Contributors | ISC | Face kept; hands split into a long minute hand and a short hour hand, a centre dot and the turning motion added (replaces the earlier `gauge`) |
| `waiting` | Waiting: hourglass, the sand drains slowly from the top bulb, then it turns over (6 s) | Lucide `hourglass` https://lucide.dev/icons/hourglass | Lucide Contributors | ISC | Frame kept; sand, falling stream and turn-over added; later slowed |
| `late` | Late (waiting): the earlier alarm clock rings in a short burst with ring lines, then rests | none: an earlier drawing, motion drawn for this page (showcase /icons/) | - | - | - |
| `gate` | In gate: scan frame, a scan line moves up and down | Lucide `scan-line` https://lucide.dev/icons/scan-line | Lucide Contributors | ISC | Line shortened; scan motion added |
| `back` | Reverted (V3): a commit slides back along the line to the earlier one, which pulses | none: drawn for this page (showcase /icons/) | - | - | - |
| `rwait` | Reverted, waiting for a green run: return arrow plus three waiting dots | Lucide `undo-2` (arrow); SVG Spinners `3-dots-fade` https://github.com/n3r4zzurr0/svg-spinners (dots) | Lucide Contributors; Utkarsh Verma | ISC; MIT | Arrow made smaller; dots made smaller and slowed to 1.5 s |
| `batch` | Batch running (B1): three bars (PRs) fill one after another, then clear | none: drawn for this page (showcase /icons/) | - | - | - |
| `merging` | Merging (M2): two lanes flow together into one | none: drawn for this page (showcase /icons/) | - | - | - |
| `deploying` | Deploying (D2): a rocket shakes on a flickering flame | none: drawn for this page (showcase /icons/) | - | - | - |
| `building` | Building (U2): blocks drop in one by one into a small stack, then clear | none: drawn for this page (showcase /icons/) | - | - | - |
| `copying` | Copying (C1): a copy slides out from the sheet behind it | Lucide `copy` https://lucide.dev/icons/copy | Lucide Contributors | ISC | Front sheet slides in from the back sheet, holds, fades |
| need `mac` | Needs macOS: an apple outline | Lucide `apple` https://lucide.dev/icons/apple | Lucide Contributors | ISC | Numbers rounded; static |
| need `docker` | Needs Docker or services: a container box | Lucide `container` https://lucide.dev/icons/container | Lucide Contributors | ISC | Paths joined; static |
| need `browser` | Needs a browser: a window with tabs | Lucide `app-window` https://lucide.dev/icons/app-window | Lucide Contributors | ISC | Title bar moved down 1 unit; static |
| need `heavy` | Offloaded for heavy CPU or duration: a gauge at full | Lucide `gauge` https://lucide.dev/icons/gauge | Lucide Contributors | ISC | None; static |
| need `spill` | Spilled to overflow: an arrow out of a square | Lucide `square-arrow-out-up-right` https://lucide.dev/icons/square-arrow-out-up-right | Lucide Contributors | ISC | Paths joined; static |
| need `inplace` | In place on the agent host: a folder with a pin | Lucide `folder` https://lucide.dev/icons/folder | Lucide Contributors | ISC | Pin drawn inside; static |

All other icons (fixed, unconfirmed, refused, conflict, flaky, infra, offline, landed, passed, failed, person, late,
held, skipped, inherited, retired, shipped, closed, busy) were drawn for this page and use no third-party
source. They are static.

Sources read and not used: With Icons (MIT; style did not match), Gentleface animated icons (MIT; 16 px fill style, not
stroke), Icon Pantry tools (free, no credit; motion only, raster-like styles), Mihata wrench (free; image file), SVG
Spinners other loaders and SamHerbert SVG-Loaders (MIT; too large or too busy at 15 px), MageCDN loaders (MIT), Lordicon
and Pulsar (credit required), LottieFiles, useAnimations and other React or Lottie sets (runtime JS).

Source files and licenses were read from raw.githubusercontent.com (lucide-icons/lucide main,
cyberalien/line-md master, n3r4zzurr0/svg-spinners main).

## Notices

### Lucide (ISC)

    ISC License

    Copyright (c) 2026 Lucide Icons and Contributors

    Permission to use, copy, modify, and/or distribute this software for any
    purpose with or without fee is hereby granted, provided that the above
    copyright notice and this permission notice appear in all copies.

    THE SOFTWARE IS PROVIDED "AS IS" AND THE AUTHOR DISCLAIMS ALL WARRANTIES
    WITH REGARD TO THIS SOFTWARE INCLUDING ALL IMPLIED WARRANTIES OF
    MERCHANTABILITY AND FITNESS. IN NO EVENT SHALL THE AUTHOR BE LIABLE FOR
    ANY SPECIAL, DIRECT, INDIRECT, OR CONSEQUENTIAL DAMAGES OR ANY DAMAGES
    WHATSOEVER RESULTING FROM LOSS OF USE, DATA OR PROFITS, WHETHER IN AN
    ACTION OF CONTRACT, NEGLIGENCE OR OTHER TORTIOUS ACTION, ARISING OUT OF
    OR IN CONNECTION WITH THE USE OR PERFORMANCE OF THIS SOFTWARE.

### Feather (MIT), for Lucide icons derived from Feather (`search`)

    Copyright (c) 2013-present Cole Bemis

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

### Line MD (MIT)

    Copyright 2020 Vjacheslav Trushkin

    Permission is hereby granted, free of charge, to any person obtaining a copy of this software and associated
    documentation files (the "Software"), to deal in the Software without restriction, including without
    limitation the rights to use, copy, modify, merge, publish, distribute, sublicense, and/or sell copies of the
    Software, and to permit persons to whom the Software is furnished to do so, subject to the following
    conditions:

    The above copyright notice and this permission notice shall be included in all copies or substantial portions
    of the Software.

    THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED
    TO THE WARRANTIES OF MERCHANTABILITY, FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL
    THE AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER LIABILITY, WHETHER IN AN ACTION OF
    CONTRACT, TORT OR OTHERWISE, ARISING FROM, OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER
    DEALINGS IN THE SOFTWARE.

### SVG Spinners (MIT)

    The MIT License (MIT)

    Copyright (c) Utkarsh Verma

    Permission is hereby granted, free of charge, to any person obtaining a copy of
    this software and associated documentation files (the "Software"), to deal in
    the Software without restriction, including without limitation the rights to
    use, copy, modify, merge, publish, distribute, sublicense, and/or sell copies of
    the Software, and to permit persons to whom the Software is furnished to do so,
    subject to the following conditions:

    The above copyright notice and this permission notice shall be included in all
    copies or substantial portions of the Software.

    THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
    IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY, FITNESS
    FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE AUTHORS OR
    COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER LIABILITY, WHETHER
    IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM, OUT OF OR IN
    CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE SOFTWARE.
