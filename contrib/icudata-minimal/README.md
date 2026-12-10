Trimmed ICU data for the chDB macOS and Windows builds.

The macOS wheels and static libraries and the Windows wheel pass `-DCHDB_ICU_MINIMAL_DATA=1` (see
`contrib/icu-cmake`), which links the data in this directory instead of the full set in
`contrib/icudata`. The files have the same layout and symbol (`icudt78_dat`), but hold only four
items, 135 KB instead of 33 MB:

- `nfkc.nrm`: `normalizeUTF8NFKC`, `normalizeUTF8NFKD`
- `nfkc_cf.nrm`: `normalizeUTF8NFKCCasefold`
- `uemoji.icu`, `ulayout.icu`: the emoji and layout properties in `system.unicode`. Without them
  ICU returns false or a default value for these properties instead of an error.

The case functions (`lowerUTF8`, `upperUTF8`, `caseFoldUTF8`) and NFC and NFD
(`normalizeUTF8NFC`, `normalizeUTF8NFD`, `removeDiacriticsUTF8`) use data that ICU compiles into
its code, so they need nothing from here.

What needs the rest of ICU's data fails with an error in these builds: collations
(`ORDER BY ... COLLATE`), the `icu` tokenizer, the `name` column of `system.unicode`, and
`convertCharset` except between UTF-8, UTF-16, UTF-32, ISO-8859-1 and US-ASCII under those names
(aliases such as `latin1` fail). The Linux builds keep the full data.

`filter.json` is an ICU data filter
(https://unicode-org.github.io/icu/userguide/icu_data/buildtool.html). To regenerate the files, for
example after `contrib/icu` moves to a new ICU version, run `./generate.sh`. It builds ICU from
`contrib/icu` with that filter in a temporary directory and writes `icudt*l_dat.S`,
`darwin/icudt*l_dat.S` and `windows/icudt*l_dat.S` (COFF) with `genccode`, the tool that produced
the files in `contrib/icudata`.
