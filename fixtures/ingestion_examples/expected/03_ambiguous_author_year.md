# Expected outcome: ambiguous author-year key

## Structure and bibliography

- Title: `Peer Notes and Reading-Group Attendance`
- Author: `Lena Moss`
- Year: `2025`
- Sections: Abstract, Introduction, Methods, Results, Limitations, References.
- Bibliography type: author-year.
- The two Nguyen 2022 entries must receive distinct revision-local bibliography
  handles even though their author-year key is identical. Lewis 2020 is a third
  distinct entry.

## Citation occurrences

There are exactly two citation occurrences.

| Span | Expected references | Resolution |
| --- | --- | --- |
| `(Lewis 2020)` | Lewis 2020 | resolved |
| `Nguyen (2022)` | two plausible Nguyen 2022 entries | unresolved ambiguous citation; preserve the span and attach no guessed handle |

Both Nguyen bibliography entries are uncited because the ambiguous source span
does not identify either one. This is not a duplicate-removal case: their
printed titles differ and both references remain in the bibliography.

## Citation contexts

The Lewis context sentence is `Prior work distinguishes reminders from
accountability mechanisms (Lewis 2020).` Its next context is the local-group
study sentence.

The ambiguous context sentence is `This pattern resembles the reminder
discussion in Nguyen (2022), but the printed citation does not identify which
Nguyen work is intended.` Its previous context gives the 31-to-38 mean weekly
attendance change; its next context is the first Limitations sentence.

## Grounded summary

The summary must report 64 enrolled students, eight weeks before and after the
peer-note board, and the increase from 31 to 38 mean weekly attendees. It must
say there was no comparison group and that exam schedules, membership changes,
and incomplete sheets prevent causal attribution.
