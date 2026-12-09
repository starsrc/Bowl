package diffpatch

import (
	"bytes"
	"fmt"
	"slices"
	"strings"
)

type diffLineOpKind uint8

const (
	diffOpEqual diffLineOpKind = iota
	diffOpDelete
	diffOpInsert
)

type diffLineOp struct {
	kind   diffLineOpKind
	text   string
	oldIdx int
	newIdx int
}

type diffLines struct {
	lines      []string
	endsWithNL bool
}

func splitDiffLines(data []byte) diffLines {
	if len(data) == 0 {
		return diffLines{endsWithNL: true}
	}
	endsWithNL := data[len(data)-1] == '\n'
	trimmed := data
	if endsWithNL {
		trimmed = data[:len(data)-1]
	}
	if len(trimmed) == 0 && endsWithNL {
		return diffLines{lines: []string{""}, endsWithNL: true}
	}
	return diffLines{
		lines:      strings.Split(string(trimmed), "\n"),
		endsWithNL: endsWithNL,
	}
}

func computeLineOps(oldLines, newLines []string) []diffLineOp {
	n := len(oldLines)
	m := len(newLines)

	prefix := 0
	for prefix < n && prefix < m && oldLines[prefix] == newLines[prefix] {
		prefix++
	}
	suffix := 0
	for suffix < n-prefix && suffix < m-prefix && oldLines[n-1-suffix] == newLines[m-1-suffix] {
		suffix++
	}

	var ops []diffLineOp
	for i := range prefix {
		ops = append(ops, diffLineOp{kind: diffOpEqual, text: oldLines[i], oldIdx: i, newIdx: i})
	}

	midOld := oldLines[prefix : n-suffix]
	midNew := newLines[prefix : m-suffix]
	ops = append(ops, computeMyersMiddle(midOld, midNew, prefix)...)

	for i := range suffix {
		oi := n - suffix + i
		ni := m - suffix + i
		ops = append(ops, diffLineOp{kind: diffOpEqual, text: oldLines[oi], oldIdx: oi, newIdx: ni})
	}
	return ops
}

func computeMyersMiddle(a, b []string, baseOffset int) []diffLineOp {
	n := len(a)
	m := len(b)
	if n == 0 && m == 0 {
		return nil
	}
	if n == 0 {
		ops := make([]diffLineOp, m)
		for j, line := range b {
			ops[j] = diffLineOp{kind: diffOpInsert, text: line, oldIdx: baseOffset, newIdx: baseOffset + j}
		}
		return ops
	}
	if m == 0 {
		ops := make([]diffLineOp, n)
		for i, line := range a {
			ops[i] = diffLineOp{kind: diffOpDelete, text: line, oldIdx: baseOffset + i, newIdx: baseOffset}
		}
		return ops
	}

	maxD := min(n+m, MaxMyersEditDist)
	v := make([]int, 2*maxD+1)
	offset := maxD
	trace := make([][]int, 0, min(maxD+1, 64))

	found := false
	for d := 0; d <= maxD; d++ {
		snap := make([]int, len(v))
		copy(snap, v)
		trace = append(trace, snap)

		for k := -d; k <= d; k += 2 {
			var x int
			if k == -d || (k != d && v[offset+k-1] < v[offset+k+1]) {
				x = v[offset+k+1]
			} else {
				x = v[offset+k-1] + 1
			}
			y := x - k
			for x < n && y < m && a[x] == b[y] {
				x++
				y++
			}
			v[offset+k] = x
			if x >= n && y >= m {
				found = true
				break
			}
		}
		if found {
			break
		}
	}

	if !found {
		ops := make([]diffLineOp, 0, n+m)
		for i, line := range a {
			ops = append(ops, diffLineOp{kind: diffOpDelete, text: line, oldIdx: baseOffset + i, newIdx: baseOffset})
		}
		for j, line := range b {
			ops = append(ops, diffLineOp{kind: diffOpInsert, text: line, oldIdx: baseOffset + n, newIdx: baseOffset + j})
		}
		return ops
	}

	var revOps []diffLineOp
	x, y := n, m
	for d := len(trace) - 1; d > 0; d-- {
		prevV := trace[d]
		k := x - y
		var prevK int
		if k == -d || (k != d && prevV[offset+k-1] < prevV[offset+k+1]) {
			prevK = k + 1
		} else {
			prevK = k - 1
		}
		prevX := prevV[offset+prevK]
		prevY := prevX - prevK

		for x > prevX && y > prevY {
			x--
			y--
			revOps = append(revOps, diffLineOp{
				kind:   diffOpEqual,
				text:   a[x],
				oldIdx: baseOffset + x,
				newIdx: baseOffset + y,
			})
		}
		if x > prevX {
			x--
			revOps = append(revOps, diffLineOp{
				kind:   diffOpDelete,
				text:   a[x],
				oldIdx: baseOffset + x,
				newIdx: baseOffset + y,
			})
		} else if y > prevY {
			y--
			revOps = append(revOps, diffLineOp{
				kind:   diffOpInsert,
				text:   b[y],
				oldIdx: baseOffset + x,
				newIdx: baseOffset + y,
			})
		}
	}
	for x > 0 && y > 0 {
		x--
		y--
		revOps = append(revOps, diffLineOp{
			kind:   diffOpEqual,
			text:   a[x],
			oldIdx: baseOffset + x,
			newIdx: baseOffset + y,
		})
	}

	slices.Reverse(revOps)
	return revOps
}

func FormatUnifiedDiff(oldLabel, newLabel string, oldData, newData []byte) string {
	if bytes.Equal(oldData, newData) {
		return ""
	}
	oldParsed := splitDiffLines(oldData)
	newParsed := splitDiffLines(newData)
	ops := computeLineOps(oldParsed.lines, newParsed.lines)
	if len(ops) == 0 {
		return ""
	}

	const contextLines = 3
	type hunkRange struct {
		start int
		end   int
	}
	var hunks []hunkRange
	for i := 0; i < len(ops); i++ {
		if ops[i].kind == diffOpEqual {
			continue
		}
		hStart := max(0, i-contextLines)
		hEnd := i + 1
		for hEnd < len(ops) {
			if ops[hEnd].kind != diffOpEqual {
				hEnd++
				continue
			}

			nextChange := -1
			limit := min(len(ops), hEnd+2*contextLines+1)
			for j := hEnd; j < limit; j++ {
				if ops[j].kind != diffOpEqual {
					nextChange = j
					break
				}
			}
			if nextChange >= 0 {
				hEnd = nextChange + 1
			} else {
				hEnd = min(len(ops), hEnd+contextLines)
				break
			}
		}
		hunks = append(hunks, hunkRange{start: hStart, end: hEnd})
		i = hEnd - 1
	}
	if len(hunks) == 0 {
		return ""
	}

	var sb strings.Builder
	fmt.Fprintf(&sb, "--- %s\n+++ %s\n", oldLabel, newLabel)
	for _, hr := range hunks {
		hOps := ops[hr.start:hr.end]
		oldCount := 0
		newCount := 0
		oldStart := 0
		newStart := 0
		for _, op := range hOps {
			switch op.kind {
			case diffOpEqual:
				if oldCount == 0 {
					oldStart = op.oldIdx + 1
				}
				if newCount == 0 {
					newStart = op.newIdx + 1
				}
				oldCount++
				newCount++
			case diffOpDelete:
				if oldCount == 0 {
					oldStart = op.oldIdx + 1
				}
				if newCount == 0 {
					newStart = op.newIdx
				}
				oldCount++
			case diffOpInsert:
				if oldCount == 0 {
					oldStart = op.oldIdx
				}
				if newCount == 0 {
					newStart = op.newIdx + 1
				}
				newCount++
			}
		}

		fmt.Fprintf(&sb, "@@ -%d,%d +%d,%d @@\n", oldStart, oldCount, newStart, newCount)
		for _, op := range hOps {
			switch op.kind {
			case diffOpEqual:
				fmt.Fprintf(&sb, " %s\n", op.text)
			case diffOpDelete:
				fmt.Fprintf(&sb, "-%s\n", op.text)
				if !oldParsed.endsWithNL && op.oldIdx == len(oldParsed.lines)-1 {
					sb.WriteString("\\ No newline at end of file\n")
				}
			case diffOpInsert:
				fmt.Fprintf(&sb, "+%s\n", op.text)
				if !newParsed.endsWithNL && op.newIdx == len(newParsed.lines)-1 {
					sb.WriteString("\\ No newline at end of file\n")
				}
			}
		}
	}
	return sb.String()
}
