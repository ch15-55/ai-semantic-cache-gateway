param(
    [Parameter(Mandatory=$true)][string]$ToolchainRoot,
    [string]$Go = "go"
)
$ErrorActionPreference = 'Stop'
$projectRoot = (Resolve-Path (Join-Path $PSScriptRoot '../..')).Path
$gccRoot = (Resolve-Path -LiteralPath $ToolchainRoot).Path.Replace('\','/')
if ($gccRoot -match '[^\x00-\x7f]' -or $gccRoot.Contains(' ')) {
    throw 'Use an ASCII path without spaces for the GCC distribution or its junction.'
}
$compiler = "$gccRoot/bin/gcc.exe"
if (-not (Test-Path -LiteralPath $compiler)) { throw 'gcc.exe is missing' }
$env:PATH = "$gccRoot/bin;$env:PATH"
$env:CC = "$compiler -B$gccRoot/lib/gcc/x86_64-w64-mingw32/16.2.0/ -B$gccRoot/x86_64-w64-mingw32/lib/"
$env:CGO_ENABLED = '1'
$env:GOWORK = 'off'
$env:GOFLAGS = ''
$env:GOOS = 'windows'
$env:GOARCH = 'amd64'
$env:GOAMD64 = 'v1'
Push-Location -LiteralPath $projectRoot
try {
    # Only race test images receive this fixed layout. Gateway build flags and
    # Windows process mitigation settings remain independent of this script.
    & $Go test -race -p 1 -mod=readonly '-ldflags=-extldflags=-Wl,--disable-dynamicbase,--disable-high-entropy-va,--image-base,0x140000000' ./internal/api ./internal/cache ./internal/registry ./internal/routing -count=1
    exit $LASTEXITCODE
} finally { Pop-Location }
