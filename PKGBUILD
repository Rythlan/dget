# Maintainer: Rythlan
pkgname=dwget
pkgver=1.2.0
pkgrel=1
pkgdesc="small parallel resumable downloader"
arch=('x86_64')
url="https://github.com/Rythlan/dwget"
makedepends=('go')
options=('!debug')

source=("dwget-$pkgver.tar.gz::$url/archive/refs/tags/v$pkgver.tar.gz")
sha256sums=('bd35e9da70c4a67de058d9c0e7de23bdd2dea9fcb2a61bde110e6b4b5294af5b')

build() {
	cd "$srcdir/dwget-$pkgver"
	CGO_ENABLED=0 go build -trimpath \
		-ldflags="-s -w -X github.com/Rythlan/dwget/internal/dl.Version=$pkgver" \
		-o "$srcdir/$pkgname" ./cmd/dwget
}

check() {
	cd "$srcdir/dwget-$pkgver"
	go test ./...
}

package() {
	install -Dm755 "$srcdir/$pkgname" "$pkgdir/usr/bin/$pkgname"
}