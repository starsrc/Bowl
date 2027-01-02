package env

import (
	"fmt"
	"path"
	"slices"
	"strconv"
	"strings"

	"github.com/starsrc/bowl/internal/layer"
)

const defaultRootfsPath = "/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin"

type ConflictStrategy string

const (
	StrategyStrict    ConflictStrategy = "strict"
	StrategyOverwrite ConflictStrategy = "overwrite"
	StrategyPatch     ConflictStrategy = "patch"
)

type BlockKind uint8

const (
	BlockRootfs BlockKind = iota + 1
	BlockTool
	BlockData
)

func (k BlockKind) String() string {
	switch k {
	case BlockRootfs:
		return "ROOTFS"
	case BlockTool:
		return "TOOL"
	case BlockData:
		return "DATA"
	default:
		return "UNKNOWN"
	}
}

type CopyOp struct {
	Src string
	Dst string
}

type BuildOp struct {
	Copy *CopyOp
	Run  string
}

type LayerBlock struct {
	Kind      BlockKind
	Ref       string
	OutputRef string
	Prefix    string
	ABI       layer.ABI
	Ops       []BuildOp
	Path      []string
	Env       map[string]string
	MountPath string
	Strategy  ConflictStrategy
}

type Spec struct {
	Platform      layer.Platform
	VCPU          int
	MemoryMB      int
	DiskSizeBytes int64
	Blocks        []LayerBlock
	Env           map[string]string
	Workdir       string
	User          string
}

func (s Spec) CopySources() []string {
	var sources []string
	seen := make(map[string]struct{})
	for _, blk := range s.Blocks {
		for _, op := range blk.Ops {
			if op.Copy == nil {
				continue
			}
			src := path.Clean(op.Copy.Src)
			if _, ok := seen[src]; !ok {
				seen[src] = struct{}{}
				sources = append(sources, src)
			}
		}
	}
	return sources
}

type StackEntry struct {
	Ref         string
	Config      layer.Config
	DetectedABI layer.ABI
	MountPath   string
	Strategy    ConflictStrategy
}

type ValidatedStack struct {
	Entries       []StackEntry
	RootfsEndIdx  int
	RootfsABI     layer.ABI
	NeedsABICheck bool
	Platform      layer.Platform
	Runtime       layer.RuntimeConfig
}

type logicalLine struct {
	lineNo   int
	indented bool
	text     string
}

func ParseEnvfile(raw string) (Spec, error) {
	lines, err := scanLogicalLines(raw)
	if err != nil {
		return Spec{}, err
	}

	var spec Spec
	activeIdx := -1
	seenNonRootfs := false

	for _, ln := range lines {
		cmd, rest := strings.ToUpper(ln.text), ""
		if idx := strings.IndexAny(ln.text, " \t"); idx >= 0 {
			cmd, rest = strings.ToUpper(ln.text[:idx]), strings.TrimSpace(ln.text[idx:])
		}

		if ln.indented {
			if activeIdx < 0 {
				return Spec{}, fmt.Errorf("%w: line %d: indented directive %q without preceding block", ErrInvalidInput, ln.lineNo, cmd)
			}
			if err := parseBlockDirective(&spec.Blocks[activeIdx], ln.lineNo, cmd, rest); err != nil {
				return Spec{}, err
			}
			continue
		}

		activeIdx = -1
		switch cmd {
		case "PLATFORM":
			args := strings.Fields(rest)
			if len(args) != 1 || spec.Platform != (layer.Platform{}) {
				return Spec{}, fmt.Errorf("%w: line %d: invalid PLATFORM directive", ErrInvalidInput, ln.lineNo)
			}
			osName, arch, ok := strings.Cut(args[0], "/")
			if !ok || (osName != "linux" && osName != "any") || (arch != "amd64" && arch != "arm64" && arch != "any") {
				return Spec{}, fmt.Errorf("%w: line %d: invalid platform %q", ErrInvalidInput, ln.lineNo, args[0])
			}
			spec.Platform = layer.Platform{OS: osName, Arch: arch}

		case "VCPU":
			args := strings.Fields(rest)
			if len(args) != 1 || spec.VCPU != 0 {
				return Spec{}, fmt.Errorf("%w: line %d: invalid VCPU directive", ErrInvalidInput, ln.lineNo)
			}
			v, err := strconv.Atoi(args[0])
			if err != nil || v <= 0 {
				return Spec{}, fmt.Errorf("%w: line %d: invalid VCPU %q", ErrInvalidInput, ln.lineNo, args[0])
			}
			spec.VCPU = v

		case "MEMORY_MB":
			args := strings.Fields(rest)
			if len(args) != 1 || spec.MemoryMB != 0 {
				return Spec{}, fmt.Errorf("%w: line %d: invalid MEMORY_MB directive", ErrInvalidInput, ln.lineNo)
			}
			v, err := strconv.Atoi(args[0])
			if err != nil || v <= 0 {
				return Spec{}, fmt.Errorf("%w: line %d: invalid MEMORY_MB %q", ErrInvalidInput, ln.lineNo, args[0])
			}
			spec.MemoryMB = v

		case "DISK_SIZE":
			args := strings.Fields(rest)
			if len(args) != 1 || spec.DiskSizeBytes != 0 {
				return Spec{}, fmt.Errorf("%w: line %d: invalid DISK_SIZE directive", ErrInvalidInput, ln.lineNo)
			}
			v, err := strconv.ParseInt(args[0], 10, 64)
			if err != nil || v <= 0 {
				return Spec{}, fmt.Errorf("%w: line %d: invalid DISK_SIZE %q", ErrInvalidInput, ln.lineNo, args[0])
			}
			spec.DiskSizeBytes = v

		case "ROOTFS":
			if seenNonRootfs {
				return Spec{}, fmt.Errorf("%w: line %d: ROOTFS cannot appear after TOOL or DATA", ErrPolicyViolation, ln.lineNo)
			}
			args := strings.Fields(rest)
			blk := LayerBlock{Kind: BlockRootfs}
			switch len(args) {
			case 1:
				blk.Ref = args[0]
			case 3:
				if !strings.EqualFold(args[1], "AS") {
					return Spec{}, fmt.Errorf("%w: line %d: invalid ROOTFS directive", ErrInvalidInput, ln.lineNo)
				}
				if err := layer.ValidateUserRef(args[2]); err != nil {
					return Spec{}, fmt.Errorf("line %d: %w", ln.lineNo, mapLayerErr(err))
				}
				blk.Ref = args[0]
				blk.OutputRef = args[2]
			default:
				return Spec{}, fmt.Errorf("%w: line %d: invalid ROOTFS directive", ErrInvalidInput, ln.lineNo)
			}
			spec.Blocks = append(spec.Blocks, blk)
			activeIdx = len(spec.Blocks) - 1

		case "TOOL":
			seenNonRootfs = true
			args := strings.Fields(rest)
			blk := LayerBlock{Kind: BlockTool}
			switch len(args) {
			case 0:
			case 1:
				if strings.EqualFold(args[0], "AS") {
					return Spec{}, fmt.Errorf("%w: line %d: TOOL AS requires output ref", ErrInvalidInput, ln.lineNo)
				}
				blk.Ref = args[0]
			case 2:
				if !strings.EqualFold(args[0], "AS") {
					return Spec{}, fmt.Errorf("%w: line %d: invalid TOOL directive", ErrInvalidInput, ln.lineNo)
				}
				if err := layer.ValidateUserRef(args[1]); err != nil {
					return Spec{}, fmt.Errorf("line %d: %w", ln.lineNo, mapLayerErr(err))
				}
				blk.OutputRef = args[1]
			default:
				return Spec{}, fmt.Errorf("%w: line %d: invalid TOOL directive", ErrInvalidInput, ln.lineNo)
			}
			spec.Blocks = append(spec.Blocks, blk)
			activeIdx = len(spec.Blocks) - 1

		case "DATA":
			seenNonRootfs = true
			args := strings.Fields(rest)
			blk := LayerBlock{Kind: BlockData}
			switch {
			case len(args) == 0:
			case strings.EqualFold(args[0], "AS"):
				if len(args) != 2 {
					return Spec{}, fmt.Errorf("%w: line %d: invalid DATA AS directive", ErrInvalidInput, ln.lineNo)
				}
				if err := layer.ValidateUserRef(args[1]); err != nil {
					return Spec{}, fmt.Errorf("line %d: %w", ln.lineNo, mapLayerErr(err))
				}
				blk.OutputRef = args[1]
			default:
				blk.Ref = args[0]
				for i := 1; i < len(args); i += 2 {
					if i+1 >= len(args) {
						return Spec{}, fmt.Errorf("%w: line %d: invalid DATA directive", ErrInvalidInput, ln.lineNo)
					}
					kw := strings.ToUpper(args[i])
					if kw != "MOUNT" && kw != "STRATEGY" {
						return Spec{}, fmt.Errorf("%w: line %d: unknown DATA option %q", ErrInvalidInput, ln.lineNo, kw)
					}
					if err := parseBlockDirective(&blk, ln.lineNo, kw, args[i+1]); err != nil {
						return Spec{}, err
					}
				}
			}
			spec.Blocks = append(spec.Blocks, blk)
			activeIdx = len(spec.Blocks) - 1

		case "ENV":
			k, v, ok := strings.Cut(rest, "=")
			if !ok {
				return Spec{}, fmt.Errorf("%w: line %d: ENV requires KEY=VALUE", ErrInvalidInput, ln.lineNo)
			}
			if err := layer.ValidateEnvVar(k, v); err != nil {
				return Spec{}, fmt.Errorf("line %d: %w", ln.lineNo, mapLayerErr(err))
			}
			if spec.Env == nil {
				spec.Env = make(map[string]string)
			}
			spec.Env[k] = v

		case "WORKDIR":
			args := strings.Fields(rest)
			if len(args) != 1 || !isCanonicalAbsPath(args[0]) {
				return Spec{}, fmt.Errorf("%w: line %d: invalid WORKDIR %q", ErrInvalidInput, ln.lineNo, rest)
			}
			spec.Workdir = args[0]

		case "USER":
			args := strings.Fields(rest)
			if len(args) != 1 || strings.IndexByte(args[0], 0) >= 0 {
				return Spec{}, fmt.Errorf("%w: line %d: invalid USER %q", ErrInvalidInput, ln.lineNo, rest)
			}
			spec.User = args[0]

		default:
			return Spec{}, fmt.Errorf("%w: line %d: unknown directive %q", ErrInvalidInput, ln.lineNo, cmd)
		}
	}

	if len(spec.Blocks) == 0 {
		return Spec{}, fmt.Errorf("%w: envfile requires at least one ROOTFS, TOOL, or DATA block", ErrInvalidInput)
	}

	seenOutputs := make(map[string]struct{})
	for i, blk := range spec.Blocks {
		if blk.OutputRef != "" {
			if _, dup := seenOutputs[blk.OutputRef]; dup {
				return Spec{}, fmt.Errorf("%w: duplicate output ref %q", ErrInvalidInput, blk.OutputRef)
			}
			seenOutputs[blk.OutputRef] = struct{}{}
		}
		if (blk.Kind == BlockTool || blk.Kind == BlockData) && blk.Ref == "" && len(blk.Ops) == 0 {
			return Spec{}, fmt.Errorf("%w: block %d (%s): inline block requires at least one COPY or RUN", ErrInvalidInput, i, blk.Kind)
		}
		if blk.Prefix != "" {
			for _, p := range blk.Path {
				if p != blk.Prefix && !strings.HasPrefix(p, blk.Prefix+"/") {
					return Spec{}, fmt.Errorf("%w: block %d (%s): PATH %q escapes prefix %q", ErrPolicyViolation, i, blk.Kind, p, blk.Prefix)
				}
			}
			for _, op := range blk.Ops {
				if op.Copy == nil {
					continue
				}
				cleanDst := path.Clean(op.Copy.Dst)
				if cleanDst != blk.Prefix && !strings.HasPrefix(cleanDst, blk.Prefix+"/") {
					return Spec{}, fmt.Errorf("%w: block %d (%s): COPY dst %q escapes prefix %q", ErrPolicyViolation, i, blk.Kind, op.Copy.Dst, blk.Prefix)
				}
			}
		}
	}

	return spec, nil
}

func scanLogicalLines(raw string) ([]logicalLine, error) {
	var out []logicalLine
	var cur logicalLine
	var buf strings.Builder
	inCont := false

	for i, rawLine := range strings.Split(raw, "\n") {
		lineNo := i + 1
		phys := strings.TrimSuffix(rawLine, "\r")
		trimmed := strings.TrimSpace(phys)
		if trimmed == "" {
			if inCont {
				return nil, fmt.Errorf("%w: line %d: blank line inside line continuation", ErrInvalidInput, lineNo)
			}
			continue
		}
		if strings.HasPrefix(trimmed, "#") {
			continue
		}
		trimmedRight := strings.TrimRight(phys, " \t")
		cont := strings.HasSuffix(trimmedRight, "\\")
		body := trimmedRight
		if cont {
			body = body[:len(body)-1]
		}
		if !inCont {
			cur = logicalLine{
				lineNo:   lineNo,
				indented: phys[0] == ' ' || phys[0] == '\t',
			}
			buf.Reset()
			buf.WriteString(strings.TrimLeft(body, " \t"))
		} else {
			if buf.Len() > 0 && (phys[0] == ' ' || phys[0] == '\t') {
				last := buf.String()[buf.Len()-1]
				if last != ' ' && last != '\t' {
					buf.WriteByte(' ')
				}
			}
			buf.WriteString(strings.TrimLeft(body, " \t"))
		}
		if cont {
			inCont = true
			continue
		}
		inCont = false
		cur.text = strings.TrimSpace(buf.String())
		out = append(out, cur)
	}
	if inCont {
		return nil, fmt.Errorf("%w: line %d: unterminated line continuation", ErrInvalidInput, cur.lineNo)
	}
	return out, nil
}

func parseBlockDirective(blk *LayerBlock, lineNo int, cmd, rest string) error {
	isPureRef := blk.Kind != BlockRootfs && blk.Ref != ""

	switch cmd {
	case "COPY":
		if isPureRef {
			return fmt.Errorf("%w: line %d: pure-ref %s block cannot contain COPY", ErrInvalidInput, lineNo, blk.Kind)
		}
		args := strings.Fields(rest)
		if len(args) != 2 {
			return fmt.Errorf("%w: line %d: COPY requires <src> <dst>", ErrInvalidInput, lineNo)
		}
		src, dst := args[0], args[1]
		if strings.IndexByte(src, 0) >= 0 || strings.HasPrefix(src, "/") {
			return fmt.Errorf("%w: line %d: COPY src %q must be a relative path", ErrInvalidInput, lineNo, src)
		}
		cleanedSrc := path.Clean(src)
		if cleanedSrc == ".." || strings.HasPrefix(cleanedSrc, "../") {
			return fmt.Errorf("%w: line %d: COPY src %q escapes build context", ErrInvalidInput, lineNo, src)
		}
		if strings.IndexByte(dst, 0) >= 0 || !strings.HasPrefix(dst, "/") || slices.Contains(strings.Split(dst, "/"), "..") {
			return fmt.Errorf("%w: line %d: invalid COPY dst %q", ErrInvalidInput, lineNo, dst)
		}
		blk.Ops = append(blk.Ops, BuildOp{Copy: &CopyOp{Src: src, Dst: dst}})
		return nil

	case "RUN":
		if isPureRef {
			return fmt.Errorf("%w: line %d: pure-ref %s block cannot contain RUN", ErrInvalidInput, lineNo, blk.Kind)
		}
		if rest == "" {
			return fmt.Errorf("%w: line %d: RUN requires a command", ErrInvalidInput, lineNo)
		}
		blk.Ops = append(blk.Ops, BuildOp{Run: rest})
		return nil

	case "PREFIX":
		if blk.Kind == BlockRootfs || isPureRef {
			return fmt.Errorf("%w: line %d: PREFIX is not allowed in this %s block", ErrInvalidInput, lineNo, blk.Kind)
		}
		args := strings.Fields(rest)
		if len(args) != 1 || blk.Prefix != "" {
			return fmt.Errorf("%w: line %d: invalid PREFIX directive", ErrInvalidInput, lineNo)
		}
		var err error
		if blk.Kind == BlockTool {
			err = layer.ValidateToolPrefix(args[0])
		} else {
			err = layer.ValidateDataPrefix(args[0])
		}
		if err != nil {
			return fmt.Errorf("line %d: %w", lineNo, mapLayerErr(err))
		}
		blk.Prefix = args[0]
		return nil

	case "ABI":
		if blk.Kind != BlockTool || isPureRef {
			return fmt.Errorf("%w: line %d: ABI is only allowed in inline TOOL block", ErrInvalidInput, lineNo)
		}
		args := strings.Fields(rest)
		if len(args) != 1 || blk.ABI != "" {
			return fmt.Errorf("%w: line %d: invalid ABI directive", ErrInvalidInput, lineNo)
		}
		abi := layer.ABI(args[0])
		switch abi {
		case layer.ABIStatic, layer.ABIGlibc, layer.ABIMusl, layer.ABIAny:
		default:
			return fmt.Errorf("%w: line %d: invalid ABI %q", ErrInvalidInput, lineNo, args[0])
		}
		blk.ABI = abi
		return nil

	case "PATH":
		if blk.Kind != BlockTool || isPureRef {
			return fmt.Errorf("%w: line %d: PATH is only allowed in inline TOOL block", ErrInvalidInput, lineNo)
		}
		args := strings.Fields(rest)
		if len(args) != 1 || !isCanonicalAbsPath(args[0]) {
			return fmt.Errorf("%w: line %d: invalid PATH %q", ErrInvalidInput, lineNo, rest)
		}
		blk.Path = append(blk.Path, args[0])
		return nil

	case "ENV":
		if blk.Kind != BlockTool || isPureRef {
			return fmt.Errorf("%w: line %d: ENV is only allowed in inline TOOL block", ErrInvalidInput, lineNo)
		}
		k, v, ok := strings.Cut(rest, "=")
		if !ok {
			return fmt.Errorf("%w: line %d: ENV requires KEY=VALUE", ErrInvalidInput, lineNo)
		}
		if err := layer.ValidateEnvVar(k, v); err != nil {
			return fmt.Errorf("line %d: %w", lineNo, mapLayerErr(err))
		}
		if k == "PATH" {
			return fmt.Errorf("%w: line %d: TOOL block must not set ENV PATH (use PATH directive)", ErrPolicyViolation, lineNo)
		}
		if blk.Env == nil {
			blk.Env = make(map[string]string)
		}
		blk.Env[k] = v
		return nil

	case "MOUNT":
		if blk.Kind != BlockData {
			return fmt.Errorf("%w: line %d: MOUNT is only allowed in DATA block", ErrInvalidInput, lineNo)
		}
		args := strings.Fields(rest)
		if len(args) != 1 || blk.MountPath != "" {
			return fmt.Errorf("%w: line %d: invalid MOUNT directive", ErrInvalidInput, lineNo)
		}
		if err := layer.ValidateDataPrefix(args[0]); err != nil {
			return fmt.Errorf("line %d: %w", lineNo, mapLayerErr(err))
		}
		blk.MountPath = args[0]
		return nil

	case "STRATEGY":
		if blk.Kind != BlockData {
			return fmt.Errorf("%w: line %d: STRATEGY is only allowed in DATA block", ErrInvalidInput, lineNo)
		}
		args := strings.Fields(rest)
		if len(args) != 1 || blk.Strategy != "" {
			return fmt.Errorf("%w: line %d: invalid STRATEGY directive", ErrInvalidInput, lineNo)
		}
		strat, err := parseStrategy(args[0])
		if err != nil {
			return fmt.Errorf("line %d: %w", lineNo, err)
		}
		blk.Strategy = strat
		return nil

	default:
		return fmt.Errorf("%w: line %d: unknown directive %q in %s block", ErrInvalidInput, lineNo, cmd, blk.Kind)
	}
}

func parseStrategy(raw string) (ConflictStrategy, error) {
	strat := ConflictStrategy(raw)
	switch strat {
	case StrategyStrict, StrategyOverwrite, StrategyPatch:
		return strat, nil
	default:
		return "", fmt.Errorf("%w: invalid strategy %q", ErrInvalidInput, raw)
	}
}

func ValidateStack(entries []StackEntry, spec Spec) (ValidatedStack, error) {
	if len(entries) == 0 {
		return ValidatedStack{}, fmt.Errorf("%w: layer stack must not be empty", ErrInvalidInput)
	}
	for k, v := range spec.Env {
		if err := layer.ValidateEnvVar(k, v); err != nil {
			return ValidatedStack{}, fmt.Errorf("env override: %w", mapLayerErr(err))
		}
	}
	if spec.Workdir != "" && !isCanonicalAbsPath(spec.Workdir) {
		return ValidatedStack{}, fmt.Errorf("%w: invalid workdir %q", ErrInvalidInput, spec.Workdir)
	}

	targetOS := spec.Platform.OS
	targetArch := spec.Platform.Arch
	if targetOS != "" && targetOS != "any" && targetOS != "linux" {
		return ValidatedStack{}, fmt.Errorf("%w: invalid target platform os %q", ErrInvalidInput, targetOS)
	}
	if targetArch != "" && targetArch != "any" && targetArch != "amd64" && targetArch != "arm64" {
		return ValidatedStack{}, fmt.Errorf("%w: invalid target platform arch %q", ErrInvalidInput, targetArch)
	}

	validated := make([]StackEntry, len(entries))
	rootfsEndIdx := -1
	seenNonRootfs := false
	hasTool := false
	var rootfsABI layer.ABI

	for i, e := range entries {
		cfg := e.Config
		if err := layer.ValidateConfig(&cfg); err != nil {
			return ValidatedStack{}, fmt.Errorf("layer %d (%s): %w", i, e.Ref, mapLayerErr(err))
		}
		mountPath := e.MountPath
		strategy := e.Strategy

		switch cfg.Kind {
		case layer.KindRootfs:
			if seenNonRootfs {
				return ValidatedStack{}, fmt.Errorf("%w: rootfs layer %q cannot appear after tool or data layers", ErrPolicyViolation, e.Ref)
			}
			if mountPath != "" && mountPath != "/" {
				return ValidatedStack{}, fmt.Errorf("%w: rootfs layer %q mount_path must be /, got %q", ErrPolicyViolation, e.Ref, mountPath)
			}
			if strategy != "" {
				return ValidatedStack{}, fmt.Errorf("%w: rootfs layer %q must not specify conflict strategy %q", ErrPolicyViolation, e.Ref, strategy)
			}
			mountPath = "/"
			rootfsEndIdx = i
			if cfg.Compat.ABI == layer.ABIGlibc || cfg.Compat.ABI == layer.ABIMusl || cfg.Compat.ABI == layer.ABIStatic {
				rootfsABI = cfg.Compat.ABI
			} else if e.DetectedABI == layer.ABIGlibc || e.DetectedABI == layer.ABIMusl {
				rootfsABI = e.DetectedABI
			} else if e.DetectedABI == layer.ABIUnknown && rootfsABI == "" {
				rootfsABI = layer.ABIUnknown
			}

		case layer.KindTool:
			seenNonRootfs = true
			hasTool = true
			if mountPath != "" && mountPath != cfg.Prefix {
				return ValidatedStack{}, fmt.Errorf("%w: tool layer %q mount_path override %q is forbidden (fixed prefix %q)", ErrPolicyViolation, e.Ref, mountPath, cfg.Prefix)
			}
			mountPath = cfg.Prefix
			if strategy == "" {
				strategy = StrategyStrict
			}
			if strategy != StrategyStrict {
				return ValidatedStack{}, fmt.Errorf("%w: tool layer %q does not allow conflict strategy %q", ErrPolicyViolation, e.Ref, strategy)
			}

		case layer.KindData:
			seenNonRootfs = true
			if mountPath == "" {
				mountPath = cfg.Prefix
			} else if err := layer.ValidateDataPrefix(mountPath); err != nil {
				return ValidatedStack{}, fmt.Errorf("data layer %q mount_path: %w", e.Ref, mapLayerErr(err))
			}
			if strategy == "" {
				strategy = StrategyStrict
			} else if _, err := parseStrategy(string(strategy)); err != nil {
				return ValidatedStack{}, fmt.Errorf("data layer %q: %w", e.Ref, err)
			}
		}

		if cfg.Compat.OS != "" && cfg.Compat.OS != "any" {
			if targetOS == "" || targetOS == "any" {
				targetOS = cfg.Compat.OS
			} else if cfg.Compat.OS != targetOS {
				return ValidatedStack{}, fmt.Errorf("%w: layer %q os %q does not match target os %q", ErrIncompatible, e.Ref, cfg.Compat.OS, targetOS)
			}
		}
		if cfg.Compat.Arch != "" && cfg.Compat.Arch != "any" {
			if targetArch == "" || targetArch == "any" {
				targetArch = cfg.Compat.Arch
			} else if cfg.Compat.Arch != targetArch {
				return ValidatedStack{}, fmt.Errorf("%w: layer %q arch %q does not match target arch %q", ErrIncompatible, e.Ref, cfg.Compat.Arch, targetArch)
			}
		}

		validated[i] = StackEntry{
			Ref:         e.Ref,
			Config:      cfg,
			DetectedABI: e.DetectedABI,
			MountPath:   mountPath,
			Strategy:    strategy,
		}
	}

	if hasTool && rootfsEndIdx < 0 {
		return ValidatedStack{}, fmt.Errorf("%w: tool layers require a base rootfs layer", ErrPolicyViolation)
	}

	needsABICheck := false
	if rootfsEndIdx >= 0 && hasTool {
		if rootfsABI == "" || rootfsABI == layer.ABIAny {
			needsABICheck = true
		} else {
			for _, e := range validated[rootfsEndIdx+1:] {
				if e.Config.Kind == layer.KindTool {
					if err := layer.CheckABICompatibility(rootfsABI, e.Config.Compat.ABI); err != nil {
						return ValidatedStack{}, fmt.Errorf("layer %q: %w", e.Ref, mapLayerErr(err))
					}
				}
			}
		}
	}

	var rt layer.RuntimeConfig
	envMap := make(map[string]string)
	var basePaths, toolPaths []string

	if rootfsEndIdx >= 0 {
		for _, e := range validated[:rootfsEndIdx+1] {
			if e.Config.Runtime == nil {
				continue
			}
			if e.Config.Runtime.Workdir != "" {
				rt.Workdir = e.Config.Runtime.Workdir
			}
			if e.Config.Runtime.User != "" {
				rt.User = e.Config.Runtime.User
			}
			if len(e.Config.Runtime.Path) > 0 {
				basePaths = slices.Clone(e.Config.Runtime.Path)
			}
			for k, v := range e.Config.Runtime.Env {
				if k == "PATH" {
					basePaths = splitPathEnv(v)
				} else {
					envMap[k] = v
				}
			}
		}
		if len(basePaths) == 0 {
			basePaths = splitPathEnv(defaultRootfsPath)
		}
	}

	for _, e := range validated[rootfsEndIdx+1:] {
		if e.Config.Kind != layer.KindTool || e.Config.Runtime == nil {
			continue
		}
		toolPaths = append(toolPaths, e.Config.Runtime.Path...)
		keys := make([]string, 0, len(e.Config.Runtime.Env))
		for k := range e.Config.Runtime.Env {
			keys = append(keys, k)
		}
		slices.Sort(keys)
		for _, k := range keys {
			v := e.Config.Runtime.Env[k]
			if _, overridden := spec.Env[k]; overridden {
				continue
			}
			if existing, exists := envMap[k]; exists && existing != v {
				return ValidatedStack{}, fmt.Errorf("%w: env variable %q conflict (%q vs %q from layer %q)", ErrConflict, k, existing, v, e.Ref)
			}
			envMap[k] = v
		}
	}

	rawPaths := append(toolPaths, basePaths...)
	for k, v := range spec.Env {
		if k == "PATH" {
			rawPaths = splitPathEnv(v)
		} else {
			envMap[k] = v
		}
	}
	if len(rawPaths) > 0 {
		seen := make(map[string]struct{}, len(rawPaths))
		effectivePaths := make([]string, 0, len(rawPaths))
		for _, p := range rawPaths {
			if _, ok := seen[p]; !ok {
				seen[p] = struct{}{}
				effectivePaths = append(effectivePaths, p)
			}
		}
		rt.Path = effectivePaths
		envMap["PATH"] = strings.Join(effectivePaths, ":")
	} else if overridePath, ok := spec.Env["PATH"]; ok {
		envMap["PATH"] = overridePath
	}
	if len(envMap) > 0 {
		rt.Env = envMap
	}
	if spec.Workdir != "" {
		rt.Workdir = spec.Workdir
	}
	if spec.User != "" {
		rt.User = spec.User
	}

	return ValidatedStack{
		Entries:       validated,
		RootfsEndIdx:  rootfsEndIdx,
		RootfsABI:     rootfsABI,
		NeedsABICheck: needsABICheck,
		Platform:      layer.Platform{OS: targetOS, Arch: targetArch},
		Runtime:       rt,
	}, nil
}

func splitPathEnv(raw string) []string {
	var out []string
	for p := range strings.SplitSeq(raw, ":") {
		if p != "" {
			out = append(out, p)
		}
	}
	return out
}

func isCanonicalAbsPath(p string) bool {
	return p == "/" || (len(p) > 0 && p[0] == '/' && !strings.HasSuffix(p, "/") && path.Clean(p) == p)
}
