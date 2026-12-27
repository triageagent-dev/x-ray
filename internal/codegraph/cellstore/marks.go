package cellstore

import (
	"context"
	"strconv"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/selection"
	"k8s.io/client-go/util/retry"
	"sigs.k8s.io/controller-runtime/pkg/client"

	mcell "github.com/triageagent-dev/x-ray/v2/api/v1"
	"github.com/triageagent-dev/x-ray/v2/internal/codegraph/engine"
	"github.com/triageagent-dev/x-ray/v2/internal/shard"
)

// A forgotten note leaves a mark: its cell stays for a while, without the note.
// If the cell went at once, its name would be free, and a write of a replica that
// was cut off or paused, sent before the note was forgotten, would create it again
// (ADR-073, rule 9; docs/tla/Shard.tla, Tombstone). A version that knows no marks
// skips a cell without a note, and writes over it when the note is saved again.

const (
	// LabelShard is the number of the shard a note belongs to.
	LabelShard = labelPrefix + "shard"
	// labelForgotten selects the marks.
	labelForgotten = labelPrefix + "forgotten"

	statusForgotten = "forgotten"

	// markFor is how long a mark stays: longer than any request can be on its way.
	markFor = 10 * time.Minute
)

func noteLabels(label string) map[string]string {
	return map[string]string{labelKind: "notes", labelMap: sum(label)[:32], LabelShard: strconv.Itoa(ShardOf(label))}
}

// ShardOf returns the shard of a notes map: its tenant's, and for a map that is
// no tenant's one of its own.
func ShardOf(label string) int {
	if t, ok := engine.LabelTenant(label); ok {
		return shard.Of(t)
	}
	return shard.Of("\x00map\x00" + label)
}

func forgottenSpec(s *mcell.MemoryCellSpec) bool {
	return s.Kind == kindNote && s.Status == statusForgotten
}
func forgotten(c *mcell.MemoryCell) bool { return forgottenSpec(&c.Spec) }

// mark replaces the note in the cell name by a mark. Nothing of the note is left
// in it. A cell that is gone stays gone.
func (n *Notes) mark(ctx context.Context, name string) error {
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		var cur mcell.MemoryCell
		if err := n.c.Get(ctx, client.ObjectKey{Namespace: n.ns, Name: name}, &cur); err != nil {
			return client.IgnoreNotFound(err)
		}
		if forgotten(&cur) {
			return nil
		}
		makeMark(&cur)
		return client.IgnoreNotFound(n.c.Update(ctx, &cur))
	})
}

// makeMark makes the cell of a note its mark.
func makeMark(c *mcell.MemoryCell) {
	if c.Labels == nil {
		c.Labels = map[string]string{}
	}
	c.Labels[labelForgotten] = "true"
	label := c.Annotations[annMap]
	c.Annotations = map[string]string{annMap: label}
	c.Spec = mcell.MemoryCellSpec{
		ID: c.Name, Kind: kindNote, Scope: "private", Subject: label, Title: "Forgotten note",
		Confidence: "1.0", Status: statusForgotten, CreatedAt: now(), UpdatedAt: now(),
	}
}

// SweepMarks removes the marks that have stood long enough and returns how many.
// A mark that became a note again meanwhile is left alone.
func (n *Notes) SweepMarks(ctx context.Context, at time.Time) (int, error) {
	cells, err := n.list(ctx, client.MatchingLabels{labelKind: "notes", labelForgotten: "true"})
	if err != nil {
		return 0, err
	}
	gone := 0
	for i := range cells {
		c := &cells[i]
		if !forgotten(c) || at.Sub(c.Spec.UpdatedAt.Time) < markFor {
			continue
		}
		err := n.c.Delete(ctx, c, client.Preconditions{UID: &c.UID, ResourceVersion: &c.ResourceVersion})
		if err == nil {
			gone++
		} else if !apierrors.IsNotFound(err) && !apierrors.IsConflict(err) {
			return gone, err
		}
	}
	return gone, nil
}

// LabelShards gives the notes that have no shard label theirs, and returns how many
// it changed. It is to be run again and again: a replica of an older version, during
// an update, writes notes without one and takes it off the notes it changes.
func (n *Notes) LabelShards(ctx context.Context) (int, error) {
	none, err := labels.NewRequirement(LabelShard, selection.DoesNotExist, nil)
	if err != nil {
		return 0, err
	}
	cells, err := n.list(ctx, client.MatchingLabelsSelector{Selector: labels.SelectorFromSet(labels.Set{labelKind: "notes"}).Add(*none)})
	if err != nil {
		return 0, err
	}
	done := 0
	for i := range cells {
		want := strconv.Itoa(ShardOf(cells[i].Annotations[annMap]))
		err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
			var cur mcell.MemoryCell
			if err := n.c.Get(ctx, client.ObjectKeyFromObject(&cells[i]), &cur); err != nil {
				return err
			}
			metav1.SetMetaDataLabel(&cur.ObjectMeta, LabelShard, want)
			return n.c.Update(ctx, &cur)
		})
		if err == nil {
			done++
		} else if !apierrors.IsNotFound(err) {
			return done, err
		}
	}
	return done, nil
}
