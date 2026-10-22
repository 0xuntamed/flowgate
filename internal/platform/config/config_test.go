package config

import (
	"flag"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type inner struct {
	Level string `env:"LEVEL" default:"info"`
}

type testConfig struct {
	Addr   string        `env:"ADDR" default:":8080" usage:"listen address"`
	Count  int           `env:"COUNT" default:"3"`
	Wait   time.Duration `env:"WAIT" default:"2s"`
	Debug  bool          `env:"DEBUG"`
	Seed   uint64        `env:"SEED" default:"1"`
	Models []string      `env:"MODELS" default:"a, b"`
	Inner  inner
}

func (c testConfig) Validate() error {
	var p Problems
	if c.Count < 1 {
		p.Add("COUNT must be at least 1, got %d", c.Count)
	}
	if c.Addr == "" {
		p.Add("ADDR must be set")
	}
	return p.Err()
}

func load(t *testing.T, args, environ []string) (testConfig, []string, error) {
	t.Helper()
	var c testConfig
	warnings, err := Load("T_", args, environ, &c)
	return c, warnings, err
}

func TestDefaults(t *testing.T) {
	c, warnings, err := load(t, nil, nil)
	require.NoError(t, err)
	assert.Empty(t, warnings)
	assert.Equal(t, testConfig{
		Addr: ":8080", Count: 3, Wait: 2 * time.Second, Seed: 1,
		Models: []string{"a", "b"}, Inner: inner{Level: "info"},
	}, c)
}

func TestEnvOverridesDefaultAndFlagOverridesEnv(t *testing.T) {
	env := []string{"T_ADDR=:9000", "T_COUNT=5", "T_LEVEL=debug", "T_MODELS=x", "OTHER=ignored"}
	c, _, err := load(t, []string{"-count", "7", "-debug"}, env)
	require.NoError(t, err)
	assert.Equal(t, ":9000", c.Addr, "env beats default")
	assert.Equal(t, 7, c.Count, "flag beats env")
	assert.True(t, c.Debug, "a bool flag needs no value")
	assert.Equal(t, "debug", c.Inner.Level, "nested structs are loaded")
	assert.Equal(t, []string{"x"}, c.Models)
}

func TestReportsAllBadValuesTogether(t *testing.T) {
	_, _, err := load(t, nil, []string{"T_COUNT=many", "T_WAIT=soon"})
	require.Error(t, err)
	assert.ErrorContains(t, err, `T_COUNT="many"`)
	assert.ErrorContains(t, err, `T_WAIT="soon"`)
}

func TestReportsAllValidationProblemsTogether(t *testing.T) {
	_, _, err := load(t, nil, []string{"T_COUNT=0", "T_ADDR="})
	require.Error(t, err)
	assert.ErrorContains(t, err, "COUNT must be at least 1")
	assert.ErrorContains(t, err, "ADDR must be set")
}

func TestWarnsAboutUnknownVariables(t *testing.T) {
	_, warnings, err := load(t, nil, []string{"T_ADRR=:1", "T_ADDR=:2"})
	require.NoError(t, err)
	assert.Equal(t, []string{"unknown environment variable T_ADRR"}, warnings)
}

func TestRejectsStrayArguments(t *testing.T) {
	_, _, err := load(t, []string{"extra"}, nil)
	assert.ErrorContains(t, err, "unexpected arguments: extra")
}

func TestHelp(t *testing.T) {
	_, _, err := load(t, []string{"-h"}, nil)
	assert.ErrorIs(t, err, flag.ErrHelp)

	var c testConfig
	usage := Usage("T_", &c)
	assert.Contains(t, usage, `-addr (T_ADDR) default ":8080"`)
	assert.Contains(t, usage, "listen address")
}

func TestRejectsNonPointer(t *testing.T) {
	_, err := Load("T_", nil, nil, testConfig{})
	assert.Error(t, err)
}
