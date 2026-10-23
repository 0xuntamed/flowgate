package limiter

// DayMs is one UTC day in milliseconds. Times are Unix milliseconds, so the
// day of t is t / DayMs.
const DayMs = 86_400_000

// Daily is a tenant's daily token cap (FR-QUO-04). A zero Cap means none.
// Tokens count toward the day the request arrived, as in the ledger.
type Daily struct {
	Cap  int64
	day  int64
	used int64
}

// Reserve counts tokens toward today. It fails if they would pass the cap,
// and then says how long until the next UTC day.
func (d *Daily) Reserve(now, tokens int64) (ok bool, retryAfterMs int64) {
	panic("not implemented")
}

// Settle corrects a reservation made on day arrivedDay to the tokens used. A
// request that arrived on an earlier day changes nothing.
func (d *Daily) Settle(now, arrivedDay, reserved, actual int64) {
	panic("not implemented")
}

// Seed sets the tokens already used today, from the ledger at startup.
func (d *Daily) Seed(now, used int64) {
	panic("not implemented")
}

// Used returns the tokens counted toward the day of now.
func (d *Daily) Used(now int64) int64 {
	panic("not implemented")
}
