# Documentation memory

Lessons from reviews of the documentation in this folder. Follow them when you write or review documentation here.
Each one cites the review thread it came from and the commit that acted on it: open them to
check that a lesson still holds. The mr-dream flow adds, sharpens, and retires lessons each
week, and a person reviews every change in a merge request. Edit this file through that flow,
not by hand.

## Writing

- Say what users run and see, not how the code decides: a matching rule gets one plain clause, such as "When the name might refer to more than one definition, `grep` adds no mark." (Source: knowledge-graph!3610#note_4366808577, fixed in 7fc4c8d6)
- Copy example output from a test that asserts it or from the format code at the MR head. An example written from memory or from the old documentation misses marks the command prints. (Source: knowledge-graph!3610#note_4370313076, fixed in 7d5206d2; knowledge-graph!3610#note_4366812807)
- A new option joins the page's existing options table or list, not a list item of its own. (Source: knowledge-graph!3610#note_4370313145)
- The product computes: "determines", "detects", "resolves", never "tells", "knows", or "thinks"; "might" for possibility and "can" for ability, never "could"; one-word verbs, such as "omits", not "leaves out". The documentation lint flags the common cases. (Source: knowledge-graph!3610#note_4384617390; knowledge-graph!3610#note_4384617408; knowledge-graph!3610#note_4384617427)
- Name the subject again instead of "it", "they", or "their" when a sentence has two nouns it might refer to, and give a count its noun: "more than five definitions", not "more than five". (Source: knowledge-graph!3610#note_4384617443; knowledge-graph!3610#note_4384617462)

## Reviewing

- List items about different tasks need subtopics or a table, even when the list is short. (Source: knowledge-graph!3610#note_4367242175)
