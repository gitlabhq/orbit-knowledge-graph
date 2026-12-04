import unittest

from check import check

SOURCE = """\
#[test]
fn plain_test() {}

#[tokio::test]
#[serial]
async fn async_test() {}

#[test]
// unit-test: timing guarantee of a crypto primitive
fn opted_in() {}

#[test]
// unit-test: crypto
fn short_reason() {}

// unit-test: production code cannot carry an opt-in
async fn seed(ctx: &TestContext) {}
""".splitlines()


class CheckTest(unittest.TestCase):
    def test_every_test_without_an_opt_in_is_rejected(self):
        rejected, _, _ = check("p.rs", SOURCE)
        self.assertEqual(rejected, ["p.rs/plain_test/2", "p.rs/async_test/6"])

    def test_short_reasons_are_reported_separately(self):
        _, short, _ = check("p.rs", SOURCE)
        self.assertEqual(short, ["p.rs/short_reason/14"])

    def test_opt_ins_outside_a_test_are_rejected(self):
        _, _, stray = check("p.rs", SOURCE)
        self.assertEqual(stray, ["p.rs:16"])

    def test_opted_in_tests_pass(self):
        rejected, short, _ = check("p.rs", SOURCE)
        names = {entry.split("/")[1] for entry in rejected + short}
        self.assertNotIn("opted_in", names)


if __name__ == "__main__":
    unittest.main()
