// Command powercut replays the log of a dm-log-writes device onto an empty
// image, as the disk would be after a power cut at a mark: every write up to
// the last flush (or forced write) before the mark, and nothing after it.
//
//	powercut LOG IMAGE MARK
//
// LOG is the log device or its file, IMAGE a new file of the device's size.
// The format is the kernel's (drivers/md/dm-log-writes.c): a super block, then
// one header for each write, followed by its bytes.
package main

import (
	"encoding/binary"
	"fmt"
	"io"
	"os"
)

const (
	magic       = 0x6a736677736872
	flagFlush   = 1 << 0
	flagFUA     = 1 << 1
	flagDiscard = 1 << 2
	flagMark    = 1 << 3
)

type entry struct {
	sector, sectors, flags, dataLen uint64
	at                              int64 // where its bytes are in the log
}

func main() {
	if len(os.Args) != 4 {
		fmt.Fprintln(os.Stderr, "usage: powercut LOG IMAGE MARK")
		os.Exit(2)
	}
	if err := run(os.Args[1], os.Args[2], os.Args[3]); err != nil {
		fmt.Fprintln(os.Stderr, "powercut:", err)
		os.Exit(1)
	}
}

func run(logPath, imagePath, mark string) error {
	log, err := os.Open(logPath)
	if err != nil {
		return err
	}
	defer log.Close()
	head := make([]byte, 32)
	if _, err := io.ReadFull(log, head); err != nil {
		return err
	}
	if binary.LittleEndian.Uint64(head) != magic || binary.LittleEndian.Uint64(head[8:]) != 1 {
		return fmt.Errorf("%s is not a version 1 write log", logPath)
	}
	count := binary.LittleEndian.Uint64(head[16:])
	sector := int64(binary.LittleEndian.Uint32(head[24:]))
	var entries []entry
	last, found := -1, false
	off := sector
	for i := uint64(0); i < count && !found; i++ {
		h := make([]byte, 32)
		if _, err := log.ReadAt(h, off); err != nil {
			return fmt.Errorf("entry %d: %w", i, err)
		}
		e := entry{binary.LittleEndian.Uint64(h), binary.LittleEndian.Uint64(h[8:]), binary.LittleEndian.Uint64(h[16:]), binary.LittleEndian.Uint64(h[24:]), off + sector}
		off += sector
		switch {
		case e.flags&flagMark != 0:
			// The name of a mark follows its header in the same sector.
			name := make([]byte, e.dataLen)
			if _, err := log.ReadAt(name, off-sector+32); err != nil {
				return err
			}
			found = string(name) == mark
		case e.flags&flagDiscard != 0:
		default:
			off += int64(e.sectors) * sector
		}
		if !found {
			entries = append(entries, e)
			if e.flags&(flagFlush|flagFUA) != 0 {
				last = len(entries) - 1
			}
		}
	}
	if !found {
		return fmt.Errorf("mark %q is not in the log", mark)
	}
	image, err := os.OpenFile(imagePath, os.O_WRONLY, 0)
	if err != nil {
		return err
	}
	defer image.Close()
	var written, dropped uint64
	buf := make([]byte, 1<<20)
	for i, e := range entries {
		if e.flags&(flagMark|flagDiscard) != 0 || e.sectors == 0 {
			continue
		}
		if i > last {
			dropped += e.sectors * uint64(sector)
			continue
		}
		for done := int64(0); done < int64(e.sectors)*sector; {
			n := min(int64(len(buf)), int64(e.sectors)*sector-done)
			if _, err := log.ReadAt(buf[:n], e.at+done); err != nil {
				return err
			}
			if _, err := image.WriteAt(buf[:n], int64(e.sector)*sector+done); err != nil {
				return err
			}
			done += n
		}
		written += e.sectors * uint64(sector)
	}
	fmt.Printf("%d writes before the mark, %d up to the last flush; %d MiB replayed, %d KiB after the last flush lost\n",
		len(entries), last+1, written>>20, dropped>>10)
	return image.Sync()
}
