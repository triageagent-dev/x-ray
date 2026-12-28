package index

// crowdedTestVec returns a dim-length vector near the shared query axis
// (axis 0), perturbed on a private axis so distinct calls produce distinct
// but near-identical-to-query vectors — the "populous kind" side of the
// crowding-out regression below.
func crowdedTestVec(dim, i int) []float32 {
	v := make([]float32, dim)
	v[0] = 1
	v[(i%(dim-1))+1] = 0.01
	return v
}

// farTestVec returns a dim-length vector orthogonal to the query axis,
// distinguished by index i — the "rare kind" side of the regression: cos ≈ 0
// to the query, so it never surfaces in a global top-K ranked by similarity
// to the query.
func farTestVec(dim, i int) []float32 {
	v := make([]float32, dim)
	v[(i%(dim-4))+4] = 1
	return v
}
