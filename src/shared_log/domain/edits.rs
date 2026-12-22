/// One edit of a text. Places and lengths count bytes of UTF-8, in the text as it is
/// after the edits before this one.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TextEdit {
    /// Which of the document's texts.
    pub text: String,
    /// Where it begins.
    pub at: usize,
    /// How much goes.
    pub delete: usize,
    /// What comes in its place.
    pub insert: String,
}

impl TextEdit {
    /// Does the edit to `text`. `None` when it isn't inside the text, or would cut a
    /// letter in two. Nothing changes then.
    pub fn apply(&self, text: &mut String) -> Option<()> {
        let end = self.at.checked_add(self.delete)?;
        text.get(self.at..end)?;
        text.replace_range(self.at..end, &self.insert);
        Some(())
    }
}
