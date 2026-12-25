# dget

small downloader. parallel + resumable. one static binary, zero deps.

hobby project. tested on linux only.

```
⬇ model.gguf ████████████████░░░░░░░░  62.9% 10.7GB/16.9GB eta 5s 1.07MB/s x4
✔ model.gguf  16.9GB in 16s (1.05MB/s)  sha256 ok
```

## use

```sh
dget https://example.com/big.iso   # name comes from the url
dget -x 8 URL                      # more connections (default 4)
dget --auto URL                    # start at 4, grow if the server keeps up
dget --limit 5M URL                # be nice to your neighbors
dget --sha256 <hex> URL            # verify at the end
dget -o out.bin URL                # name it yourself
dget -d ~/dl URL                   # save into a folder
dget url1 url2                     # several at once
```

ctrl-c stops it, run the same command again, it resumes.
`dget -h` for the rest.

exit: 0 ok · 1 failed · 2 bad args · 130 interrupted (resume works)

## safety

- tls on. never downgrades https to http.
- resume checks size + etag. server swapped the file? starts over.
- bad sha256 → partial file deleted, not kept.
- the real name only appears via atomic rename. half-written files never
  become the final file.

## build

```sh
make          # ./dget, ~6mb static
make test
make install  # /usr/local/bin
```

## layout

```
cmd/dget      flags + signals
internal/dl   everything else
```

might not get updated often. use at your own risk.