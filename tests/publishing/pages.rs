use super::*;

#[test]
fn a_list_that_never_ends_is_malformed() {
    let mut pages = Pages::at_most(3);
    assert_eq!(pages.has_more(Some("a".into())), Ok(true));
    assert_eq!(pages.after(), Some("a"));
    assert_eq!(pages.has_more(Some("b".into())), Ok(true));
    let endless = pages.has_more(Some("a".into()));
    assert_eq!(endless, Err(ShelfProblem::Malformed));
}

#[test]
fn a_page_that_repeats_itself_is_malformed() {
    let mut pages = Pages::at_most(9);
    assert_eq!(pages.has_more(Some("a".into())), Ok(true));
    let repeated = pages.has_more(Some("a".into()));
    assert_eq!(repeated, Err(ShelfProblem::Malformed));
    assert_eq!(pages.has_more(None), Ok(false));
}
