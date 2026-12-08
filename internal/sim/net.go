package sim

import "math/rand/v2"

// Net is SimNet: a directed link matrix plus network weather
// (docs/PLAN.md §7.2). Node positions are 0..n-1. Partitions are edits of
// up[from][to], so asymmetric partitions are a single edit.
type Net struct {
	up      [][]bool
	weather NetWeather
}

func newNet(n int, w NetWeather) *Net {
	up := make([][]bool, n)
	for i := range up {
		up[i] = make([]bool, n)
		for j := range up[i] {
			up[i][j] = true
		}
	}
	return &Net{up: up, weather: w}
}

// Up reports whether messages from position from reach position to.
func (n *Net) Up(from, to int) bool { return n.up[from][to] }

// SetLink sets the directed link from -> to.
func (n *Net) SetLink(from, to int, up bool) { n.up[from][to] = up }

// Isolate cuts every link to and from position i.
func (n *Net) Isolate(i int) {
	for j := range n.up {
		if j != i {
			n.up[i][j] = false
			n.up[j][i] = false
		}
	}
}

// Heal restores every link.
func (n *Net) Heal() {
	for i := range n.up {
		for j := range n.up[i] {
			n.up[i][j] = true
		}
	}
}

// Split cuts every link, in both directions, between the positions in group
// and the others. Links inside each side are left as they are.
func (n *Net) Split(group []int) {
	in := make([]bool, len(n.up))
	for _, i := range group {
		in[i] = true
	}
	for i := range n.up {
		for j := range n.up {
			if in[i] != in[j] {
				n.up[i][j] = false
			}
		}
	}
}

// CutOutbound cuts every link from position i to the others: i still hears
// the cluster, but nobody hears i.
func (n *Net) CutOutbound(i int) {
	for j := range n.up {
		if j != i {
			n.up[i][j] = false
		}
	}
}

// CutInbound cuts every link from the others to position i: i is heard,
// but hears nobody.
func (n *Net) CutInbound(i int) {
	for j := range n.up {
		if j != i {
			n.up[j][i] = false
		}
	}
}

// Weather returns the current network weather.
func (n *Net) Weather() NetWeather { return n.weather }

// SetWeather replaces the network weather.
func (n *Net) SetWeather(w NetWeather) { n.weather = w }

// plan decides the fate of one message sent now from -> to: it returns the
// delivery delay of each copy to deliver (none if the message is dropped,
// two if it is duplicated). Random values are drawn in a fixed order.
func (n *Net) plan(r *rand.Rand, from, to int) []int64 {
	if !n.up[from][to] {
		return nil
	}
	return n.planClient(r)
}

// planClient decides the fate of one message between a client and a
// server, like plan: the weather (delay, loss, duplication) applies, but
// the link matrix does not, so a partition never cuts a client off. A
// client keeps reaching a deposed leader that a partition isolated from
// its peers, as a client on the same side of a real partition would.
func (n *Net) planClient(r *rand.Rand) []int64 {
	w := n.weather
	if w.LossPercent > 0 && r.IntN(100) < w.LossPercent {
		return nil
	}
	delays := []int64{w.Delay.draw(r)}
	if w.DupPercent > 0 && r.IntN(100) < w.DupPercent {
		delays = append(delays, w.Delay.draw(r))
	}
	return delays
}
