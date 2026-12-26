# dget

small downloader. parallel + resumable. one static binary, zero deps.

hobby project. tested on linux only.

```
⬇ model.gguf ████████████████░░░░░░░░  62.9% 10.7GB/16.9GB eta 5s 1.07MB/s x4
✔ model.gguf  16.9GB in 16s (1.05MB/s)  sha256 ok
```

## Use

```sh
dget https://example.com/big.iso   # name comes from the url
dget -x 8 URL                      # more connections (default 4)
dget --auto URL                    # start at 4, grow if the server keeps up
dget --limit 5M URL                # be nice to your neighbors
dget --sha256 <hex> URL            # verify at the end
dget -o out.bin URL                # name it yourself
dget -d ~/dl URL                   # save into a folder
dget --probe URL                   # size, ranges, name — no download
dget -q URL                        # quiet: no progress, no warnings
dget url1 url2                     # one after another, not parallel
```

ctrl-c stops it, run the same command again, it resumes. fine print:
resume needs range support and an etag/last-modified from the server.
no ranges = single connection, and retries there restart from zero.
`dget -h` for the rest.

exit: 0 ok · 1 failed · 2 bad args · 130 interrupted (resume works)

## Safety

- tls on. never downgrades https to http.
- resume checks url + size + etag/last-modified. server swapped the file,
  url changed, or no validators at all? starts over.
- servers that ignore ranges or send garbage content-range get rejected.
- downloads that don't fit on disk are refused; disk nearly full → warning.
- bad sha256 → partial file deleted, not kept. (empty files checked too)
- the real name only appears via atomic rename. half-written files never
  become the final file.

## Build

```sh
make          # ./dget, ~6mb static, version stamped from git
make test
make install  # /usr/local/bin
```

on arch, the PKGBUILD does the same thing:

```sh
makepkg -si                        # build + install in one go
sudo pacman -U dget-*.pkg.tar.zst  # or install a built package
```

or just grab the `dget` binary from the releases page, no build needed.

## Layout

```
cmd/dget      flags + signals
internal/dl   everything else
```

might not get updated often. use at your own risk.