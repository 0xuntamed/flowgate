// Package config loads bootstrap settings (listen address, database URL, log
// level and similar) from environment variables and flags.
//
// It is not the policy configuration (tenants, quotas, routes). That lives in
// versioned snapshots in internal/config.
package config

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"time"
)

// Load fills out, a pointer to a struct, from defaults, then environment
// variables named prefix+NAME, then flags parsed from args.
//
// Fields are tagged `env:"NAME"`, with optional `default:"..."` and
// `usage:"..."`. The flag name is the env name in lower case with dashes, so
// LISTEN_ADDR becomes -listen-addr. Untagged struct fields are walked
// recursively. If out has a Validate() error method, it runs last.
//
// Every bad value and every validation problem is reported in one joined
// error. The warnings name environment variables that carry the prefix but
// match no field, which catches typos.
func Load(prefix string, args, environ []string, out any) (warnings []string, err error) {
	fields, err := fieldsOf(out)
	if err != nil {
		return nil, err
	}

	env := make(map[string]string)
	for _, kv := range environ {
		k, v, ok := strings.Cut(kv, "=")
		if ok && strings.HasPrefix(k, prefix) {
			env[k] = v
		}
	}

	var errs []error
	known := make(map[string]bool, len(fields))
	for _, f := range fields {
		key := prefix + f.env
		known[key] = true
		if s, ok := env[key]; ok {
			if err := set(f.value, s); err != nil {
				errs = append(errs, fmt.Errorf("%s=%q: %w", key, s, err))
			}
		}
	}
	for k := range env {
		if !known[k] {
			warnings = append(warnings, "unknown environment variable "+k)
		}
	}
	sort.Strings(warnings)

	fs := flag.NewFlagSet("", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	for _, f := range fields {
		apply := func(s string) error { return set(f.value, s) }
		if f.value.Kind() == reflect.Bool {
			fs.BoolFunc(f.flag, f.usage, apply)
		} else {
			fs.Func(f.flag, f.usage, apply)
		}
	}
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return warnings, err
		}
		errs = append(errs, err)
	} else if fs.NArg() > 0 {
		errs = append(errs, fmt.Errorf("unexpected arguments: %s", strings.Join(fs.Args(), " ")))
	}

	if v, ok := out.(interface{ Validate() error }); ok {
		if err := v.Validate(); err != nil {
			errs = append(errs, err)
		}
	}
	return warnings, errors.Join(errs...)
}

// Usage describes every setting of out: flag, environment variable, default
// and usage text, one per line.
func Usage(prefix string, out any) string {
	fields, err := fieldsOf(out)
	if err != nil {
		return err.Error()
	}
	var b strings.Builder
	for _, f := range fields {
		fmt.Fprintf(&b, "  -%s (%s%s)", f.flag, prefix, f.env)
		if f.def != "" {
			fmt.Fprintf(&b, " default %q", f.def)
		}
		if f.usage != "" {
			fmt.Fprintf(&b, "\n      %s", f.usage)
		}
		b.WriteByte('\n')
	}
	return b.String()
}

// Problems collects validation errors so that all of them are reported
// together.
type Problems []error

// Add records one problem.
func (p *Problems) Add(format string, args ...any) {
	*p = append(*p, fmt.Errorf(format, args...))
}

// Err returns the joined problems, or nil if there are none.
func (p Problems) Err() error { return errors.Join(p...) }

type field struct {
	env, flag, def, usage string
	value                 reflect.Value
}

func fieldsOf(out any) ([]field, error) {
	rv := reflect.ValueOf(out)
	if rv.Kind() != reflect.Pointer || rv.Elem().Kind() != reflect.Struct {
		return nil, errors.New("config: out must be a pointer to a struct")
	}
	var fields []field
	if err := collect(rv.Elem(), &fields); err != nil {
		return nil, err
	}
	return fields, nil
}

func collect(v reflect.Value, fields *[]field) error {
	t := v.Type()
	for i := range t.NumField() {
		sf, fv := t.Field(i), v.Field(i)
		name, tagged := sf.Tag.Lookup("env")
		if !tagged {
			if sf.Type.Kind() == reflect.Struct && sf.IsExported() {
				if err := collect(fv, fields); err != nil {
					return err
				}
			}
			continue
		}
		if !sf.IsExported() {
			return fmt.Errorf("config: field %s has an env tag but is not exported", sf.Name)
		}
		f := field{
			env:   name,
			flag:  strings.ReplaceAll(strings.ToLower(name), "_", "-"),
			usage: sf.Tag.Get("usage"),
			value: fv,
		}
		if def, ok := sf.Tag.Lookup("default"); ok {
			f.def = def
			if err := set(fv, def); err != nil {
				return fmt.Errorf("config: %s: bad default %q: %w", name, def, err)
			}
		}
		*fields = append(*fields, f)
	}
	return nil
}

var durationType = reflect.TypeFor[time.Duration]()

func set(v reflect.Value, s string) error {
	if v.Type() == durationType {
		d, err := time.ParseDuration(s)
		if err != nil {
			return err
		}
		v.SetInt(int64(d))
		return nil
	}
	switch v.Kind() {
	case reflect.String:
		v.SetString(s)
	case reflect.Bool:
		b, err := strconv.ParseBool(s)
		if err != nil {
			return err
		}
		v.SetBool(b)
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		n, err := strconv.ParseInt(s, 10, v.Type().Bits())
		if err != nil {
			return err
		}
		v.SetInt(n)
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		n, err := strconv.ParseUint(s, 10, v.Type().Bits())
		if err != nil {
			return err
		}
		v.SetUint(n)
	case reflect.Slice:
		if v.Type().Elem().Kind() != reflect.String {
			return fmt.Errorf("unsupported slice type %s", v.Type())
		}
		var items []string
		for item := range strings.SplitSeq(s, ",") {
			if item = strings.TrimSpace(item); item != "" {
				items = append(items, item)
			}
		}
		v.Set(reflect.ValueOf(items))
	default:
		return fmt.Errorf("unsupported type %s", v.Type())
	}
	return nil
}
