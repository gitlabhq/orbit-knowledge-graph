pub(crate) fn assign(patterns: usize, actuals: usize, fits: impl Fn(usize, usize) -> bool) -> bool {
    let fits: Vec<Vec<usize>> = (0..patterns)
        .map(|pattern| {
            (0..actuals)
                .filter(|&actual| fits(pattern, actual))
                .collect()
        })
        .collect();
    let mut owner = vec![None; actuals];
    (0..patterns).all(|pattern| augment(pattern, &fits, &mut owner, &mut vec![false; actuals]))
}

fn augment(
    pattern: usize,
    fits: &[Vec<usize>],
    owner: &mut [Option<usize>],
    seen: &mut [bool],
) -> bool {
    fits[pattern].iter().any(|&actual| {
        if std::mem::replace(&mut seen[actual], true) {
            return false;
        }
        let free = match owner[actual] {
            Some(other) => augment(other, fits, owner, seen),
            None => true,
        };
        if free {
            owner[actual] = Some(pattern);
        }
        free
    })
}
