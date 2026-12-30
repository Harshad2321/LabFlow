# Third-Party Notices

LabFlow is an independent standalone project that depends on third-party
open-source libraries. Upstream notices for vendored or notable dependencies
are preserved below.

## Mesa (`4.0.0a4.dev`)

- **License:** Apache License, Version 2.0
- **Source:** https://github.com/mesa/mesa
- **Snapshot provenance:** Built into `vendor/mesa-4.0.0a4.dev0-py3-none-any.whl`
  from a local ZIP snapshot of Mesa `4.0.0a4.dev` (no Git commit SHA exists for
  this snapshot).
- **Wheel SHA-256:** `9732c679984dac625a893be2e7277946c17e0be10314ae0254f7d6ff2910dc8a`
- **Upstream copyright notice (`vendor/MESA_NOTICE`):**

> Copyright 2014-2024 Core Mesa Team and contributors
>
> Licensed under the Apache License, Version 2.0 (the "License");
> you may not use this file except in compliance with the License.
> You may obtain a copy of the License at
>
>     http://www.apache.org/licenses/LICENSE-2.0

The full Apache License 2.0 text redistributed with the vendored Mesa wheel is
preserved at `vendor/MESA_LICENSE`.

## Other Runtime & Optional Dependencies

LabFlow also relies on standard Python ecosystem packages listed with exact
tested versions in `requirements.txt` and `requirements-viz.txt` (including
NumPy, Pandas, SciPy, PyArrow, tqdm, pytest, Ruff, Matplotlib, Solara, Altair,
Starlette, IPython, and Websockets). Each remains governed by its respective
upstream license.
