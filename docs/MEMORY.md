# Documentation memory

Lessons from reviews of the user documentation in `docs-gitlab-com/`. Follow them when you write or review that
documentation. Each one cites the review thread it came from and, when there is one, the commit that acted on it.
Open the cited thread or commit to check that a lesson still holds. Change this file in a merge request that a person
reviews. Once the mr-dream flow is scheduled, it adds, sharpens, and retires lessons each week. Until then, edit the
file by hand.

## Writing

- Say what users run and see, not how the code decides. A matching rule gets one plain clause, such as "When the name might refer to more than one definition, `grep` adds no mark." (Source: knowledge-graph!3610#note_4366808577, fixed in 7fc4c8d6; knowledge-graph!3610#note_4370313094, fixed in 7d5206d2)
- Copy example output from a test that asserts it or from the format code at the feature MR head. An example written from memory or from the old documentation misses marks the command prints. (Source: knowledge-graph!3610#note_4370313076, fixed in 7d5206d2; knowledge-graph!3610#note_4366812807, fixed in 7fc4c8d6)
- A new option joins the page's existing options table or list, not a list item of its own. (Source: knowledge-graph!3610#note_4370313145, fixed in 7d5206d2)
- The product computes: "determines", "detects", "resolves", never "tells", "knows", or "thinks". Use "might" for possibility and "can" for ability, never "could". Use one-word verbs, such as "omits", not "leaves out". The docs-write flow's `check.py` flags the common cases, but `mise lint:docs` does not. (Source: knowledge-graph!3610#note_4384617390; knowledge-graph!3610#note_4384617408; knowledge-graph!3610#note_4384617427)
- Name the subject again instead of "it", "they", or "their" when a sentence has two nouns it might refer to. Give a count its noun: "more than five definitions", not "more than five". (Source: knowledge-graph!3610#note_4384617443; knowledge-graph!3610#note_4384617462)

## Reviewing

- List items about different tasks need subtopics or a table when the list grows into a wall of text. (Source: knowledge-graph!3610#note_4367242175)
