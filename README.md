# diskusage

A simple, fast disk usage analyzer built in Go. It scans your directories and gives you a web-based UI to see exactly what's eating up your storage space.

The whole app is tiny, and can be easily reviewable. It will never ship your data or metadata to any remote servers. All you need to run it is packaged in the executable.

## Getting Started

If you just want to use the app, head over to the **Releases** tab and grab the latest binary for your OS (Mac, Windows, or Linux).

If you have Go installed and want to run it from source:

```bash
# clone the repo, then:
go build .
./diskusage
```

Once it's running, open `http://127.0.0.1:8765` in your browser.

