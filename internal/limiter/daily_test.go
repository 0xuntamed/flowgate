package limiter

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

// T3-03: the daily token cap (FR-QUO-04).
func TestDailyCap(t *testing.T) {
	day := int64(20_000) * DayMs // some UTC midnight
	d := Daily{Cap: 1_000}

	ok, _ := d.Reserve(day+10, 600)
	assert.True(t, ok)
	ok, retry := d.Reserve(day+20, 500)
	assert.False(t, ok, "600 + 500 passes the cap of 1,000")
	assert.Equal(t, int64(DayMs-20), retry, "until the next UTC midnight")

	d.Settle(day+30, day/DayMs, 600, 100) // used 100 of the 600
	assert.Equal(t, int64(100), d.Used(day+30))
	ok, _ = d.Reserve(day+40, 900)
	assert.True(t, ok, "the settlement made room")

	assert.Equal(t, int64(0), d.Used(day+DayMs), "a new day starts at zero")
	ok, _ = d.Reserve(day+DayMs, 1_000)
	assert.True(t, ok)
}

func TestDailySettleAcrossMidnight(t *testing.T) {
	day := int64(20_000) * DayMs
	d := Daily{Cap: 1_000}
	ok, _ := d.Reserve(day-10, 800) // just before midnight
	assert.True(t, ok)
	d.Settle(day+10, (day-10)/DayMs, 800, 50)
	assert.Equal(t, int64(0), d.Used(day+10), "yesterday's request does not count toward today")
}

func TestDailySeedAndNoCap(t *testing.T) {
	day := int64(20_000) * DayMs
	d := Daily{Cap: 1_000}
	d.Seed(day+5, 950)
	ok, _ := d.Reserve(day+6, 100)
	assert.False(t, ok, "the usage seeded from the ledger counts")

	none := Daily{}
	ok, _ = none.Reserve(day, 1<<40)
	assert.True(t, ok, "no cap")
}
