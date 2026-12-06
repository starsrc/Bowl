package cli

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
	"text/tabwriter"
	"time"

	"connectrpc.com/connect"
	"github.com/spf13/cobra"
	"github.com/spf13/pflag"

	computev1 "github.com/starsrc/bowl/gen/go/compute/v1"
	"github.com/starsrc/bowl/internal/rpc"
)

const (
	maxSecretNameBytes = 128
	maxSecretValueSize = 65536
	maxHITLTimeout     = time.Hour
)

type sandboxSecurityFlags struct {
	secrets      []string
	hitlRules    []string
	mitmEnabled  bool
	traceEnabled bool
}

func (f *sandboxSecurityFlags) bindFlags(flags *pflag.FlagSet) {
	flags.StringSliceVar(&f.secrets, "secret", nil, "Ghost Credential secret name to inject into sandbox (repeatable or comma-separated)")
	flags.BoolVar(&f.mitmEnabled, "mitm", false, "Enable TLS MITM Ghost Credential inspection for sandbox egress")
	flags.StringArrayVar(&f.hitlRules, "hitl-rule", nil, "HITL egress approval rule in <domains>:<deny|wait>[:<timeout>] format (repeatable)")
	flags.BoolVar(&f.traceEnabled, "trace", false, "Enable sandbox eBPF/security trace events")
}

func (f *sandboxSecurityFlags) build() (secretNames []string, hitlRules []*computev1.HITLRule, mitmEnabled, traceEnabled bool, err error) {
	if len(f.secrets) > 0 {
		seen := make(map[string]struct{}, len(f.secrets))
		secretNames = make([]string, 0, len(f.secrets))
		for _, raw := range f.secrets {
			name := strings.TrimSpace(raw)
			if err := validateSecretName(name); err != nil {
				return nil, nil, false, false, fmt.Errorf("invalid --secret %q: %w", raw, err)
			}
			if _, dup := seen[name]; dup {
				continue
			}
			seen[name] = struct{}{}
			secretNames = append(secretNames, name)
		}
	}
	if len(f.hitlRules) > 0 {
		hitlRules = make([]*computev1.HITLRule, 0, len(f.hitlRules))
		for _, raw := range f.hitlRules {
			rule, parseErr := parseHITLRuleSpec(raw)
			if parseErr != nil {
				return nil, nil, false, false, fmt.Errorf("invalid --hitl-rule %q: %w", raw, parseErr)
			}
			hitlRules = append(hitlRules, rule)
		}
	}
	return secretNames, hitlRules, f.mitmEnabled, f.traceEnabled, nil
}

func validateSecretName(name string) error {
	if name == "" {
		return errors.New("secret name cannot be empty")
	}
	if len(name) > maxSecretNameBytes {
		return fmt.Errorf("secret name cannot exceed %d bytes", maxSecretNameBytes)
	}
	if strings.ContainsAny(name, "=\x00") {
		return errors.New("secret name cannot contain '=' or NUL bytes")
	}
	return nil
}

func parseHITLRuleSpec(raw string) (*computev1.HITLRule, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return nil, errors.New("rule cannot be empty; expected <domains>:<deny|wait>[:<timeout>]")
	}
	parts := strings.Split(trimmed, ":")
	if len(parts) < 2 || len(parts) > 3 {
		return nil, errors.New("expected <domains>:<deny|wait>[:<timeout>]")
	}
	rawDomains := strings.Split(parts[0], ",")
	domains := make([]string, 0, len(rawDomains))
	for _, d := range rawDomains {
		clean := strings.TrimSpace(d)
		if clean == "" {
			continue
		}
		if len(clean) > maxEgressDomainBytes || strings.ContainsRune(clean, '\x00') {
			return nil, fmt.Errorf("invalid domain pattern %q", d)
		}
		domains = append(domains, clean)
	}
	if len(domains) == 0 {
		return nil, errors.New("at least one domain pattern is required")
	}
	action := strings.ToLower(strings.TrimSpace(parts[1]))
	if action != "deny" && action != "wait" {
		return nil, fmt.Errorf("action must be deny or wait, got %q", parts[1])
	}
	var timeoutMS uint32
	if len(parts) == 3 && strings.TrimSpace(parts[2]) != "" {
		dur, err := time.ParseDuration(strings.TrimSpace(parts[2]))
		if err != nil {
			return nil, fmt.Errorf("invalid timeout %q: %w", parts[2], err)
		}
		if dur <= 0 || dur > maxHITLTimeout {
			return nil, fmt.Errorf("timeout must be between 1ms and %s", maxHITLTimeout)
		}
		timeoutMS = uint32(dur.Milliseconds())
	}
	return &computev1.HITLRule{
		DomainPatterns: domains,
		Action:         action,
		TimeoutMs:      timeoutMS,
	}, nil
}

type secretInfoJSON struct {
	Name         string   `json:"name"`
	Placeholder  string   `json:"placeholder"`
	AllowedHosts []string `json:"allowed_hosts,omitempty"`
	Format       string   `json:"format"`
	IsCanary     bool     `json:"is_canary"`
	CreatedAt    string   `json:"created_at,omitempty"`
	UpdatedAt    string   `json:"updated_at,omitempty"`
}

type secretListJSON struct {
	Secrets []secretInfoJSON `json:"secrets"`
}

type secretDeleteJSON struct {
	Name    string `json:"name"`
	Deleted bool   `json:"deleted"`
}

type canaryIncidentJSON struct {
	IncidentID         string `json:"incident_id"`
	SandboxID          string `json:"sandbox_id"`
	SandboxInstanceUID string `json:"sandbox_instance_uid"`
	SecretName         string `json:"secret_name"`
	TargetHost         string `json:"target_host"`
	ForensicSnapshotID string `json:"forensic_snapshot_id,omitempty"`
	DetectedAt         string `json:"detected_at,omitempty"`
}

type canaryListJSON struct {
	Incidents []canaryIncidentJSON `json:"incidents"`
}

type pendingApprovalJSON struct {
	ApprovalID         string `json:"approval_id"`
	SandboxID          string `json:"sandbox_id"`
	SandboxInstanceUID string `json:"sandbox_instance_uid"`
	TargetHost         string `json:"target_host"`
	Port               uint32 `json:"port"`
	Method             string `json:"method,omitempty"`
	Path               string `json:"path,omitempty"`
	Status             string `json:"status"`
	Reason             string `json:"reason,omitempty"`
	CreatedAt          string `json:"created_at,omitempty"`
	ExpiresAt          string `json:"expires_at,omitempty"`
	ResolvedAt         string `json:"resolved_at,omitempty"`
}

type approvalListJSON struct {
	Approvals []pendingApprovalJSON `json:"approvals"`
}

type previewRouteJSON struct {
	PreviewID          string `json:"preview_id"`
	SandboxID          string `json:"sandbox_id"`
	SandboxInstanceUID string `json:"sandbox_instance_uid"`
	Port               uint32 `json:"port"`
	Visibility         string `json:"visibility"`
	Token              string `json:"token,omitempty"`
	URL                string `json:"url"`
	CreatedAt          string `json:"created_at,omitempty"`
}

type previewListJSON struct {
	Previews []previewRouteJSON `json:"previews"`
}

type previewDeleteJSON struct {
	PreviewID string `json:"preview_id"`
	Deleted   bool   `json:"deleted"`
}

func toSecretInfoJSON(s *computev1.SecretInfo) secretInfoJSON {
	var createdAt, updatedAt string
	if s.GetCreatedAt() != nil {
		createdAt = s.GetCreatedAt().AsTime().UTC().Format(time.RFC3339)
	}
	if s.GetUpdatedAt() != nil {
		updatedAt = s.GetUpdatedAt().AsTime().UTC().Format(time.RFC3339)
	}
	return secretInfoJSON{
		Name:         s.GetName(),
		Placeholder:  s.GetPlaceholder(),
		AllowedHosts: append([]string(nil), s.GetAllowedHosts()...),
		Format:       s.GetFormat(),
		IsCanary:     s.GetIsCanary(),
		CreatedAt:    createdAt,
		UpdatedAt:    updatedAt,
	}
}

func toCanaryIncidentJSON(inc *computev1.CanaryIncident) canaryIncidentJSON {
	var detectedAt string
	if inc.GetDetectedAt() != nil {
		detectedAt = inc.GetDetectedAt().AsTime().UTC().Format(time.RFC3339)
	}
	return canaryIncidentJSON{
		IncidentID:         inc.GetIncidentId(),
		SandboxID:          inc.GetSandboxId(),
		SandboxInstanceUID: inc.GetSandboxInstanceUid(),
		SecretName:         inc.GetSecretName(),
		TargetHost:         inc.GetTargetHost(),
		ForensicSnapshotID: inc.GetForensicSnapshotId(),
		DetectedAt:         detectedAt,
	}
}

func toCanaryIncidentJSONList(items []*computev1.CanaryIncident) []canaryIncidentJSON {
	if len(items) == 0 {
		return nil
	}
	out := make([]canaryIncidentJSON, 0, len(items))
	for _, inc := range items {
		out = append(out, toCanaryIncidentJSON(inc))
	}
	return out
}

func toPendingApprovalJSON(a *computev1.PendingApproval) pendingApprovalJSON {
	var createdAt, expiresAt, resolvedAt string
	if a.GetCreatedAt() != nil {
		createdAt = a.GetCreatedAt().AsTime().UTC().Format(time.RFC3339)
	}
	if a.GetExpiresAt() != nil {
		expiresAt = a.GetExpiresAt().AsTime().UTC().Format(time.RFC3339)
	}
	if a.GetResolvedAt() != nil {
		resolvedAt = a.GetResolvedAt().AsTime().UTC().Format(time.RFC3339)
	}
	return pendingApprovalJSON{
		ApprovalID:         a.GetApprovalId(),
		SandboxID:          a.GetSandboxId(),
		SandboxInstanceUID: a.GetSandboxInstanceUid(),
		TargetHost:         a.GetTargetHost(),
		Port:               a.GetPort(),
		Method:             a.GetMethod(),
		Path:               a.GetPath(),
		Status:             a.GetStatus(),
		Reason:             a.GetReason(),
		CreatedAt:          createdAt,
		ExpiresAt:          expiresAt,
		ResolvedAt:         resolvedAt,
	}
}

func previewVisibilityLabel(v computev1.PreviewVisibility) string {
	switch v {
	case computev1.PreviewVisibility_PREVIEW_VISIBILITY_PRIVATE:
		return "private"
	case computev1.PreviewVisibility_PREVIEW_VISIBILITY_TOKEN:
		return "token"
	default:
		return "unspecified"
	}
}

func parsePreviewVisibilityFlag(raw string) (computev1.PreviewVisibility, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "":
		return computev1.PreviewVisibility_PREVIEW_VISIBILITY_UNSPECIFIED, nil
	case "private":
		return computev1.PreviewVisibility_PREVIEW_VISIBILITY_PRIVATE, nil
	case "token":
		return computev1.PreviewVisibility_PREVIEW_VISIBILITY_TOKEN, nil
	default:
		return computev1.PreviewVisibility_PREVIEW_VISIBILITY_UNSPECIFIED, fmt.Errorf("invalid --visibility %q: must be private or token", raw)
	}
}

func toPreviewRouteJSON(r *computev1.PreviewRoute) previewRouteJSON {
	var createdAt string
	if r.GetCreatedAt() != nil {
		createdAt = r.GetCreatedAt().AsTime().UTC().Format(time.RFC3339)
	}
	return previewRouteJSON{
		PreviewID:          r.GetPreviewId(),
		SandboxID:          r.GetSandboxId(),
		SandboxInstanceUID: r.GetSandboxInstanceUid(),
		Port:               r.GetPort(),
		Visibility:         previewVisibilityLabel(r.GetVisibility()),
		Token:              r.GetToken(),
		URL:                r.GetUrl(),
		CreatedAt:          createdAt,
	}
}

func printSandboxSecurityDetail(w io.Writer, sj *sandboxJSON) {
	if len(sj.SecretNames) > 0 {
		fmt.Fprintf(w, "Secrets:        %s\n", strings.Join(sj.SecretNames, ", "))
	}
	if sj.MITMEnabled {
		fmt.Fprintln(w, "MITM:           enabled")
	}
	if sj.TraceEnabled {
		fmt.Fprintln(w, "Trace:          enabled")
	}
	if len(sj.CanaryIncidents) > 0 {
		fmt.Fprintf(w, "Canary Leaks:   %d\n", len(sj.CanaryIncidents))
	}
}

func newSandboxGroupCmd(use, short string) *cobra.Command {
	return &cobra.Command{
		Use:   use,
		Short: short,
		Args: func(cmd *cobra.Command, posArgs []string) error {
			if len(posArgs) > 0 {
				return fmt.Errorf("unknown command %q for %q", posArgs[0], cmd.CommandPath())
			}
			return nil
		},
		RunE: func(cmd *cobra.Command, _ []string) error {
			fmt.Fprint(cmd.ErrOrStderr(), cmd.UsageString())
			return &cliExitError{code: 2, silent: true}
		},
	}
}

func newSandboxSecretCmd(rt *cliRuntime, rootOpts *rootOptions) *cobra.Command {
	group := newSandboxGroupCmd("secret", "Manage Ghost Credential and Canary secrets in the host vault")
	group.AddCommand(
		newSandboxSecretSetCmd(rt, rootOpts),
		newSandboxSecretLsCmd(rt, rootOpts),
		newSandboxSecretRmCmd(rt, rootOpts),
	)
	return group
}

func newSandboxSecretSetCmd(rt *cliRuntime, rootOpts *rootOptions) *cobra.Command {
	var (
		value        string
		valueStdin   bool
		allowedHosts []string
		format       string
		isCanary     bool
	)

	cmd := &cobra.Command{
		Use:   "set <name> [value]",
		Short: "Store or update a Ghost Credential or Canary secret",
		Args:  cobra.RangeArgs(1, 2),
		RunE: func(cmd *cobra.Command, args []string) error {
			name := strings.TrimSpace(args[0])
			if err := validateSecretName(name); err != nil {
				return usageExitErr(err, false)
			}
			if len(args) == 2 {
				if cmd.Flags().Changed("value") || valueStdin {
					return usageExitErr(errors.New("cannot combine positional value with --value or --value-stdin"), false)
				}
				value = args[1]
			}
			if valueStdin {
				if cmd.Flags().Changed("value") {
					return usageExitErr(errors.New("cannot combine --value with --value-stdin"), false)
				}
				raw, readErr := io.ReadAll(io.LimitReader(rt.diskStdin, maxSecretValueSize+1))
				if readErr != nil {
					return runtimeExitErr(fmt.Errorf("read secret value from stdin: %w", readErr))
				}
				if len(raw) > maxSecretValueSize {
					return usageExitErr(fmt.Errorf("secret value exceeds maximum size of %d bytes", maxSecretValueSize), false)
				}
				value = strings.TrimRight(string(raw), "\r\n")
			}
			normFormat := strings.ToLower(strings.TrimSpace(format))
			switch normFormat {
			case "", "generic", "openai", "github", "aws", "canary":
			default:
				return usageExitErr(fmt.Errorf("invalid --format %q: must be generic, openai, github, aws, or canary", format), false)
			}
			if normFormat == "canary" {
				isCanary = true
			}
			if !isCanary && value == "" {
				return usageExitErr(errors.New("secret value is required unless --canary or --format canary is set"), false)
			}
			if strings.ContainsRune(value, '\x00') {
				return usageExitErr(errors.New("secret value cannot contain NUL bytes"), false)
			}
			hosts, err := validateDomainFlags("--allow-host", allowedHosts)
			if err != nil {
				return usageExitErr(err, false)
			}

			client, exitCode, err := rt.newComputeClient(rootOpts.endpoint, rootOpts.token)
			if err != nil {
				return &cliExitError{code: exitCode, err: err}
			}
			defer rpc.CloseComputeIdleConnections(client)

			ctx, cancel := context.WithTimeout(context.Background(), defaultSandboxRPCTimeout)
			defer cancel()

			resp, rpcErr := client.PutSecret(ctx, connect.NewRequest(&computev1.PutSecretRequest{
				Name:         name,
				Value:        value,
				AllowedHosts: hosts,
				Format:       normFormat,
				IsCanary:     isCanary,
			}))
			if rpcErr != nil {
				return mapComputeRPCError(rpcErr, "set secret failed", "")
			}
			sec := resp.Msg.GetSecret()
			if sec == nil {
				return runtimeExitErr(errors.New("server returned empty secret metadata"))
			}
			sj := toSecretInfoJSON(sec)
			if rootOpts.jsonOut {
				if code := writeDiskJSON(cmd.OutOrStdout(), cmd.ErrOrStderr(), sj); code != 0 {
					return &cliExitError{code: code, silent: true}
				}
				return nil
			}
			fmt.Fprintf(cmd.OutOrStdout(), "Secret:        %s\n", sj.Name)
			fmt.Fprintf(cmd.OutOrStdout(), "Placeholder:   %s\n", sj.Placeholder)
			fmt.Fprintf(cmd.OutOrStdout(), "Format:        %s\n", sj.Format)
			fmt.Fprintf(cmd.OutOrStdout(), "Canary:        %t\n", sj.IsCanary)
			if len(sj.AllowedHosts) > 0 {
				fmt.Fprintf(cmd.OutOrStdout(), "Allowed Hosts: %s\n", strings.Join(sj.AllowedHosts, ", "))
			}
			return nil
		},
	}

	flags := cmd.Flags()
	flags.StringVar(&value, "value", "", "Raw secret value (prefer --value-stdin to avoid shell history)")
	flags.BoolVar(&valueStdin, "value-stdin", false, "Read raw secret value from stdin")
	flags.StringSliceVar(&allowedHosts, "allow-host", nil, "Allowed destination host pattern for Ghost Credential substitution (repeatable)")
	flags.StringVar(&format, "format", "", "Ghost placeholder format: generic, openai, github, aws, or canary")
	flags.BoolVar(&isCanary, "canary", false, "Generate a Canary credential with no real backing secret")
	return cmd
}

func newSandboxSecretLsCmd(rt *cliRuntime, rootOpts *rootOptions) *cobra.Command {
	return &cobra.Command{
		Use:     "ls",
		Aliases: []string{"list"},
		Short:   "List stored secrets without revealing raw values",
		Args:    cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			client, exitCode, err := rt.newComputeClient(rootOpts.endpoint, rootOpts.token)
			if err != nil {
				return &cliExitError{code: exitCode, err: err}
			}
			defer rpc.CloseComputeIdleConnections(client)

			ctx, cancel := context.WithTimeout(context.Background(), defaultSandboxRPCTimeout)
			defer cancel()

			resp, rpcErr := client.ListSecrets(ctx, connect.NewRequest(&computev1.ListSecretsRequest{}))
			if rpcErr != nil {
				return mapComputeRPCError(rpcErr, "list secrets failed", "")
			}
			items := make([]secretInfoJSON, 0, len(resp.Msg.GetSecrets()))
			for _, s := range resp.Msg.GetSecrets() {
				items = append(items, toSecretInfoJSON(s))
			}
			if rootOpts.jsonOut {
				if code := writeDiskJSON(cmd.OutOrStdout(), cmd.ErrOrStderr(), secretListJSON{Secrets: items}); code != 0 {
					return &cliExitError{code: code, silent: true}
				}
				return nil
			}
			tw := tabwriter.NewWriter(cmd.OutOrStdout(), 0, 0, 2, ' ', 0)
			fmt.Fprintln(tw, "NAME\tFORMAT\tCANARY\tALLOWED HOSTS\tPLACEHOLDER\tUPDATED AT")
			for i := range items {
				s := &items[i]
				hosts := "-"
				if len(s.AllowedHosts) > 0 {
					hosts = strings.Join(s.AllowedHosts, ",")
				}
				fmt.Fprintf(tw, "%s\t%s\t%t\t%s\t%s\t%s\n", s.Name, s.Format, s.IsCanary, hosts, s.Placeholder, s.UpdatedAt)
			}
			_ = tw.Flush()
			return nil
		},
	}
}

func newSandboxSecretRmCmd(rt *cliRuntime, rootOpts *rootOptions) *cobra.Command {
	return &cobra.Command{
		Use:     "rm <name>",
		Aliases: []string{"delete"},
		Short:   "Remove a secret from the host vault",
		Args:    cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			name := strings.TrimSpace(args[0])
			if err := validateSecretName(name); err != nil {
				return usageExitErr(err, false)
			}
			client, exitCode, err := rt.newComputeClient(rootOpts.endpoint, rootOpts.token)
			if err != nil {
				return &cliExitError{code: exitCode, err: err}
			}
			defer rpc.CloseComputeIdleConnections(client)

			ctx, cancel := context.WithTimeout(context.Background(), defaultSandboxRPCTimeout)
			defer cancel()

			_, rpcErr := client.DeleteSecret(ctx, connect.NewRequest(&computev1.DeleteSecretRequest{Name: name}))
			if rpcErr != nil {
				return mapComputeRPCError(rpcErr, "remove secret failed", "")
			}
			if rootOpts.jsonOut {
				if code := writeDiskJSON(cmd.OutOrStdout(), cmd.ErrOrStderr(), secretDeleteJSON{Name: name, Deleted: true}); code != 0 {
					return &cliExitError{code: code, silent: true}
				}
				return nil
			}
			fmt.Fprintf(cmd.OutOrStdout(), "Removed secret %s\n", name)
			return nil
		},
	}
}

func newSandboxApprovalCmd(rt *cliRuntime, rootOpts *rootOptions) *cobra.Command {
	group := newSandboxGroupCmd("approval", "Inspect and resolve pending HITL egress approvals")
	group.AddCommand(
		newSandboxApprovalLsCmd(rt, rootOpts),
		newSandboxApprovalResolveCmd(rt, rootOpts, true),
		newSandboxApprovalResolveCmd(rt, rootOpts, false),
	)
	return group
}

func newSandboxApprovalLsCmd(rt *cliRuntime, rootOpts *rootOptions) *cobra.Command {
	var sandboxID string

	cmd := &cobra.Command{
		Use:     "ls",
		Aliases: []string{"list"},
		Short:   "List pending HITL egress approvals",
		Args:    cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			if sandboxID != "" {
				if err := validateSandboxID(sandboxID); err != nil {
					return usageExitErr(err, false)
				}
			}
			client, exitCode, err := rt.newComputeClient(rootOpts.endpoint, rootOpts.token)
			if err != nil {
				return &cliExitError{code: exitCode, err: err}
			}
			defer rpc.CloseComputeIdleConnections(client)

			ctx, cancel := context.WithTimeout(context.Background(), defaultSandboxRPCTimeout)
			defer cancel()

			resp, rpcErr := client.ListApprovals(ctx, connect.NewRequest(&computev1.ListApprovalsRequest{
				SandboxId: sandboxID,
			}))
			if rpcErr != nil {
				return mapComputeRPCError(rpcErr, "list approvals failed", sandboxID)
			}
			items := make([]pendingApprovalJSON, 0, len(resp.Msg.GetApprovals()))
			for _, a := range resp.Msg.GetApprovals() {
				items = append(items, toPendingApprovalJSON(a))
			}
			if rootOpts.jsonOut {
				if code := writeDiskJSON(cmd.OutOrStdout(), cmd.ErrOrStderr(), approvalListJSON{Approvals: items}); code != 0 {
					return &cliExitError{code: code, silent: true}
				}
				return nil
			}
			tw := tabwriter.NewWriter(cmd.OutOrStdout(), 0, 0, 2, ' ', 0)
			fmt.Fprintln(tw, "APPROVAL ID\tSANDBOX ID\tTARGET\tMETHOD\tPATH\tSTATUS\tEXPIRES AT")
			for i := range items {
				a := &items[i]
				target := a.TargetHost
				if a.Port > 0 {
					target = fmt.Sprintf("%s:%d", a.TargetHost, a.Port)
				}
				fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\t%s\t%s\n", a.ApprovalID, a.SandboxID, target, a.Method, a.Path, a.Status, a.ExpiresAt)
			}
			_ = tw.Flush()
			return nil
		},
	}

	cmd.Flags().StringVar(&sandboxID, "sandbox", "", "Filter approvals by sandbox ID")
	return cmd
}

func newSandboxApprovalResolveCmd(rt *cliRuntime, rootOpts *rootOptions, approved bool) *cobra.Command {
	var reason string
	verb := "deny"
	short := "Deny a pending HITL egress approval request"
	if approved {
		verb = "approve"
		short = "Approve a pending HITL egress approval request"
	}

	cmd := &cobra.Command{
		Use:   verb + " <approval-id>",
		Short: short,
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			approvalID := strings.TrimSpace(args[0])
			if approvalID == "" || strings.ContainsRune(approvalID, '\x00') {
				return usageExitErr(errors.New("approval-id must be non-empty without NUL bytes"), false)
			}
			if strings.ContainsRune(reason, '\x00') {
				return usageExitErr(errors.New("--reason cannot contain NUL bytes"), false)
			}
			client, exitCode, err := rt.newComputeClient(rootOpts.endpoint, rootOpts.token)
			if err != nil {
				return &cliExitError{code: exitCode, err: err}
			}
			defer rpc.CloseComputeIdleConnections(client)

			ctx, cancel := context.WithTimeout(context.Background(), defaultSandboxRPCTimeout)
			defer cancel()

			resp, rpcErr := client.ResolveApproval(ctx, connect.NewRequest(&computev1.ResolveApprovalRequest{
				ApprovalId: approvalID,
				Approved:   approved,
				Reason:     reason,
			}))
			if rpcErr != nil {
				return mapComputeRPCError(rpcErr, verb+" approval failed", "")
			}
			appr := resp.Msg.GetApproval()
			if appr == nil {
				return runtimeExitErr(errors.New("server returned empty approval metadata"))
			}
			aj := toPendingApprovalJSON(appr)
			if rootOpts.jsonOut {
				if code := writeDiskJSON(cmd.OutOrStdout(), cmd.ErrOrStderr(), aj); code != 0 {
					return &cliExitError{code: code, silent: true}
				}
				return nil
			}
			fmt.Fprintf(cmd.OutOrStdout(), "Approval %s: %s\n", aj.ApprovalID, aj.Status)
			return nil
		},
	}

	cmd.Flags().StringVar(&reason, "reason", "", "Optional operator reason recorded with the decision")
	return cmd
}

func newSandboxCanaryCmd(rt *cliRuntime, rootOpts *rootOptions) *cobra.Command {
	group := newSandboxGroupCmd("canary", "Inspect canary credential leak incidents")
	group.AddCommand(newSandboxCanaryLsCmd(rt, rootOpts))
	return group
}

func newSandboxCanaryLsCmd(rt *cliRuntime, rootOpts *rootOptions) *cobra.Command {
	var sandboxID string

	cmd := &cobra.Command{
		Use:     "ls",
		Aliases: []string{"list"},
		Short:   "List canary credential leak incidents",
		Args:    cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			if sandboxID != "" {
				if err := validateSandboxID(sandboxID); err != nil {
					return usageExitErr(err, false)
				}
			}
			client, exitCode, err := rt.newComputeClient(rootOpts.endpoint, rootOpts.token)
			if err != nil {
				return &cliExitError{code: exitCode, err: err}
			}
			defer rpc.CloseComputeIdleConnections(client)

			ctx, cancel := context.WithTimeout(context.Background(), defaultSandboxRPCTimeout)
			defer cancel()

			resp, rpcErr := client.ListCanaryIncidents(ctx, connect.NewRequest(&computev1.ListCanaryIncidentsRequest{
				SandboxId: sandboxID,
			}))
			if rpcErr != nil {
				return mapComputeRPCError(rpcErr, "list canary incidents failed", sandboxID)
			}
			items := make([]canaryIncidentJSON, 0, len(resp.Msg.GetIncidents()))
			for _, inc := range resp.Msg.GetIncidents() {
				items = append(items, toCanaryIncidentJSON(inc))
			}
			if rootOpts.jsonOut {
				if code := writeDiskJSON(cmd.OutOrStdout(), cmd.ErrOrStderr(), canaryListJSON{Incidents: items}); code != 0 {
					return &cliExitError{code: code, silent: true}
				}
				return nil
			}
			tw := tabwriter.NewWriter(cmd.OutOrStdout(), 0, 0, 2, ' ', 0)
			fmt.Fprintln(tw, "INCIDENT ID\tSANDBOX ID\tSECRET\tTARGET HOST\tFORENSIC SNAPSHOT\tDETECTED AT")
			for i := range items {
				inc := &items[i]
				snap := inc.ForensicSnapshotID
				if snap == "" {
					snap = "-"
				}
				fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\t%s\n", inc.IncidentID, inc.SandboxID, inc.SecretName, inc.TargetHost, snap, inc.DetectedAt)
			}
			_ = tw.Flush()
			return nil
		},
	}

	cmd.Flags().StringVar(&sandboxID, "sandbox", "", "Filter canary incidents by sandbox ID")
	return cmd
}

func newSandboxPreviewCmd(rt *cliRuntime, rootOpts *rootOptions) *cobra.Command {
	group := newSandboxGroupCmd("preview", "Manage sandbox preview URL routes")
	group.AddCommand(
		newSandboxPreviewCreateCmd(rt, rootOpts),
		newSandboxPreviewLsCmd(rt, rootOpts),
		newSandboxPreviewRmCmd(rt, rootOpts),
	)
	return group
}

func newSandboxPreviewCreateCmd(rt *cliRuntime, rootOpts *rootOptions) *cobra.Command {
	var (
		port       uint32
		visibility string
	)

	cmd := &cobra.Command{
		Use:   "create <sandbox-id> [port]",
		Short: "Create a preview URL route for a running sandbox port",
		Args:  cobra.RangeArgs(1, 2),
		RunE: func(cmd *cobra.Command, args []string) error {
			sandboxID := args[0]
			if err := validateSandboxID(sandboxID); err != nil {
				return usageExitErr(err, false)
			}
			effectivePort := port
			if len(args) == 2 {
				if cmd.Flags().Changed("port") {
					return usageExitErr(errors.New("cannot specify both positional port and --port"), false)
				}
				parsed, err := strconv.ParseUint(strings.TrimSpace(args[1]), 10, 32)
				if err != nil || parsed == 0 || parsed > maxEgressPortNumber {
					return usageExitErr(fmt.Errorf("invalid port %q: must be in [1, %d]", args[1], maxEgressPortNumber), false)
				}
				effectivePort = uint32(parsed)
			}
			if effectivePort == 0 || effectivePort > maxEgressPortNumber {
				return usageExitErr(fmt.Errorf("invalid --port %d: must be in [1, %d]", effectivePort, maxEgressPortNumber), false)
			}
			vis, err := parsePreviewVisibilityFlag(visibility)
			if err != nil {
				return usageExitErr(err, false)
			}

			client, exitCode, err := rt.newComputeClient(rootOpts.endpoint, rootOpts.token)
			if err != nil {
				return &cliExitError{code: exitCode, err: err}
			}
			defer rpc.CloseComputeIdleConnections(client)

			ctx, cancel := context.WithTimeout(context.Background(), defaultSandboxRPCTimeout)
			defer cancel()

			resp, rpcErr := client.CreatePreview(ctx, connect.NewRequest(&computev1.CreatePreviewRequest{
				SandboxId:  sandboxID,
				Port:       effectivePort,
				Visibility: vis,
			}))
			if rpcErr != nil {
				return mapComputeRPCError(rpcErr, "create preview failed", sandboxID)
			}
			prev := resp.Msg.GetPreview()
			if prev == nil {
				return runtimeExitErr(errors.New("server returned empty preview metadata"))
			}
			pj := toPreviewRouteJSON(prev)
			if rootOpts.jsonOut {
				if code := writeDiskJSON(cmd.OutOrStdout(), cmd.ErrOrStderr(), pj); code != 0 {
					return &cliExitError{code: code, silent: true}
				}
				return nil
			}
			fmt.Fprintf(cmd.OutOrStdout(), "Preview ID:   %s\n", pj.PreviewID)
			fmt.Fprintf(cmd.OutOrStdout(), "Sandbox ID:   %s\n", pj.SandboxID)
			fmt.Fprintf(cmd.OutOrStdout(), "Instance UID: %s\n", pj.SandboxInstanceUID)
			fmt.Fprintf(cmd.OutOrStdout(), "Port:         %d\n", pj.Port)
			fmt.Fprintf(cmd.OutOrStdout(), "Visibility:   %s\n", pj.Visibility)
			fmt.Fprintf(cmd.OutOrStdout(), "URL:          %s\n", pj.URL)
			if pj.Token != "" {
				fmt.Fprintf(cmd.OutOrStdout(), "Token:        %s\n", pj.Token)
			}
			return nil
		},
	}

	flags := cmd.Flags()
	flags.Uint32Var(&port, "port", 0, "Guest loopback port to expose (1-65535)")
	flags.StringVar(&visibility, "visibility", "", "Preview authentication visibility: private or token")
	return cmd
}

func newSandboxPreviewLsCmd(rt *cliRuntime, rootOpts *rootOptions) *cobra.Command {
	var sandboxID string

	cmd := &cobra.Command{
		Use:     "ls",
		Aliases: []string{"list"},
		Short:   "List sandbox preview URL routes",
		Args:    cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			if sandboxID != "" {
				if err := validateSandboxID(sandboxID); err != nil {
					return usageExitErr(err, false)
				}
			}
			client, exitCode, err := rt.newComputeClient(rootOpts.endpoint, rootOpts.token)
			if err != nil {
				return &cliExitError{code: exitCode, err: err}
			}
			defer rpc.CloseComputeIdleConnections(client)

			ctx, cancel := context.WithTimeout(context.Background(), defaultSandboxRPCTimeout)
			defer cancel()

			resp, rpcErr := client.ListPreviews(ctx, connect.NewRequest(&computev1.ListPreviewsRequest{
				SandboxId: sandboxID,
			}))
			if rpcErr != nil {
				return mapComputeRPCError(rpcErr, "list previews failed", sandboxID)
			}
			items := make([]previewRouteJSON, 0, len(resp.Msg.GetPreviews()))
			for _, p := range resp.Msg.GetPreviews() {
				items = append(items, toPreviewRouteJSON(p))
			}
			if rootOpts.jsonOut {
				if code := writeDiskJSON(cmd.OutOrStdout(), cmd.ErrOrStderr(), previewListJSON{Previews: items}); code != 0 {
					return &cliExitError{code: code, silent: true}
				}
				return nil
			}
			tw := tabwriter.NewWriter(cmd.OutOrStdout(), 0, 0, 2, ' ', 0)
			fmt.Fprintln(tw, "PREVIEW ID\tSANDBOX ID\tPORT\tVISIBILITY\tURL\tCREATED AT")
			for i := range items {
				p := &items[i]
				fmt.Fprintf(tw, "%s\t%s\t%d\t%s\t%s\t%s\n", p.PreviewID, p.SandboxID, p.Port, p.Visibility, p.URL, p.CreatedAt)
			}
			_ = tw.Flush()
			return nil
		},
	}

	cmd.Flags().StringVar(&sandboxID, "sandbox", "", "Filter previews by sandbox ID")
	return cmd
}

func newSandboxPreviewRmCmd(rt *cliRuntime, rootOpts *rootOptions) *cobra.Command {
	return &cobra.Command{
		Use:     "rm <preview-id>",
		Aliases: []string{"delete"},
		Short:   "Remove a preview URL route",
		Args:    cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			previewID := strings.TrimSpace(args[0])
			if previewID == "" || strings.ContainsRune(previewID, '\x00') {
				return usageExitErr(errors.New("preview-id must be non-empty without NUL bytes"), false)
			}
			client, exitCode, err := rt.newComputeClient(rootOpts.endpoint, rootOpts.token)
			if err != nil {
				return &cliExitError{code: exitCode, err: err}
			}
			defer rpc.CloseComputeIdleConnections(client)

			ctx, cancel := context.WithTimeout(context.Background(), defaultSandboxRPCTimeout)
			defer cancel()

			_, rpcErr := client.DeletePreview(ctx, connect.NewRequest(&computev1.DeletePreviewRequest{
				PreviewId: previewID,
			}))
			if rpcErr != nil {
				return mapComputeRPCError(rpcErr, "remove preview failed", "")
			}
			if rootOpts.jsonOut {
				if code := writeDiskJSON(cmd.OutOrStdout(), cmd.ErrOrStderr(), previewDeleteJSON{PreviewID: previewID, Deleted: true}); code != 0 {
					return &cliExitError{code: code, silent: true}
				}
				return nil
			}
			fmt.Fprintf(cmd.OutOrStdout(), "Removed preview %s\n", previewID)
			return nil
		},
	}
}
