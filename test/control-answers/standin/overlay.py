#!/usr/bin/env python3
"""overlay.py <juicefs source> <empty folder>: write a go build -overlay file that adds standin.go.txt. Prints its path."""
import json
import os
import sys

src, out = os.path.abspath(sys.argv[1]), os.path.abspath(sys.argv[2])
here = os.path.dirname(os.path.abspath(__file__))
replace = {f"{src}/pkg/fuse/zz_lab_control.go": f"{here}/standin.go.txt"}


def edit(name, pairs):
    with open(f"{src}/{name}") as f:
        text = f.read()
    for old, new in pairs:
        if old not in text:
            sys.exit(f"{name} has no {old!r}")
        text = text.replace(old, new)
    path = f"{out}/{os.path.basename(name)}"
    with open(path, "w") as f:
        f.write(text)
    replace[f"{src}/{name}"] = path


def at_start(func, call):
    return (func + " {\n", func + " {\n\t" + call + "\n")


edit("pkg/fuse/fuse.go", [
    at_start("func (fs *fileSystem) Open(cancel <-chan struct{}, in *fuse.OpenIn, out *fuse.OpenOut) (status fuse.Status)", "labOpen(in)"),
    at_start("func (fs *fileSystem) Read(cancel <-chan struct{}, in *fuse.ReadIn, buf []byte) (fuse.ReadResult, fuse.Status)", "labRead(in)"),
    at_start("func (fs *fileSystem) Write(cancel <-chan struct{}, in *fuse.WriteIn, data []byte) (written uint32, code fuse.Status)", "labWrite(in)"),
    at_start("func (fs *fileSystem) Flush(cancel <-chan struct{}, in *fuse.FlushIn) fuse.Status", "if labFlush(in) {\n\t\treturn fuse.OK\n\t}"),
    at_start("func (fs *fileSystem) Release(cancel <-chan struct{}, in *fuse.ReleaseIn)", "fs.labRelease(cancel, in)"),
])
if os.path.exists(f"{src}/pkg/vfs/jm_control_exchange.go"):
    edit("pkg/vfs/jm_control_exchange.go", [('jmControlPerProcess = runtime.GOOS == "darwin"', 'jmControlPerProcess = runtime.GOOS != ""')])
else:  # before patch 0044
    edit("pkg/vfs/vfs.go", [('jmIsControl(ino) && runtime.GOOS == "darwin"', 'jmIsControl(ino) && runtime.GOOS != ""')])
with open(f"{out}/overlay.json", "w") as f:
    json.dump({"Replace": replace}, f)
print(f"{out}/overlay.json")
