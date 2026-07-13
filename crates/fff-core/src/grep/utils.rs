use super::grep::{GrepMatch, GrepSearchOptions};
use crate::types::FileItem;

#[inline]
pub(crate) fn strip_line_terminators(bytes: &[u8]) -> &[u8] {
    let mut len = bytes.len();
    while len > 0 && matches!(bytes[len - 1], b'\n' | b'\r') {
        len -= 1;
    }
    &bytes[..len]
}

/// Why a grep invocation stopped searching files.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum GrepTermination {
    #[default]
    Complete,
    DeadlineExceeded,
    Aborted,
}

/// Result of a grep search with a list of matches, list of matched files, and metadata.
#[derive(Debug, Clone, Default)]
pub struct GrepResult<'a> {
    pub matches: Vec<GrepMatch>,
    /// Deduplicated file references for the returned matches.
    pub files: Vec<&'a FileItem>,
    /// Number of files actually searched in this call.
    pub total_files_searched: usize,
    /// Total number of indexed files (before filtering).
    pub total_files: usize,
    /// Total number of searchable files (after filtering out binary, too-large, etc.).
    pub filtered_file_count: usize,
    /// Number of files that contained at least one match.
    pub files_with_matches: usize,
    /// The file offset to pass for the next page. `0` if there are no more files.
    /// Callers should store this and pass it as `file_offset` in the next call.
    pub next_file_offset: usize,
    /// Unambiguous continuation offset. Unlike `next_file_offset`, `Some(0)`
    /// represents a partial search stopped before the first file completed.
    pub resume_file_offset: Option<usize>,
    /// Whether execution completed, exceeded its deadline, or was aborted.
    pub termination: GrepTermination,
    /// When regex mode fails to compile the pattern, the search falls back to
    /// literal matching and this field contains the compilation error message.
    /// The UI can display this to inform the user their regex was invalid.
    pub regex_fallback_error: Option<String>,
}

pub(crate) struct GrepProgress {
    pub(crate) files_to_search_len: usize,
    pub(crate) files_consumed: usize,
    pub(crate) total_files_searched: usize,
    pub(crate) total_files: usize,
    pub(crate) filtered_file_count: usize,
    pub(crate) termination: GrepTermination,
}

impl<'a> GrepResult<'a> {
    /// Empty result carrying only the file counts (empty query / prefilter miss)
    pub(crate) fn empty(total_files: usize, filtered_file_count: usize) -> Self {
        Self {
            total_files,
            filtered_file_count,
            ..Default::default()
        }
    }

    /// Return true when a deadline or abort stopped the search early.
    pub fn is_partial(&self) -> bool {
        self.termination != GrepTermination::Complete
    }

    pub(crate) fn collect(
        per_file_results: Vec<(usize, &'a FileItem, Vec<GrepMatch>)>,
        options: &GrepSearchOptions,
        progress: GrepProgress,
    ) -> Self {
        let mut result_files: Vec<&'a FileItem> = Vec::new();
        let mut all_matches: Vec<GrepMatch> = Vec::new();

        for (_, file, file_matches) in per_file_results {
            let file_result_idx = result_files.len();
            result_files.push(file);

            for mut grep_match in file_matches {
                grep_match.file_index = file_result_idx;
                if options.trim_whitespace {
                    grep_match.trim_leading_whitespace();
                }
                all_matches.push(grep_match);
            }
        }

        let has_more = progress.termination != GrepTermination::Complete
            || (all_matches.len() >= options.page_limit
                && progress.files_consumed < progress.files_to_search_len);
        let resume_file_offset =
            has_more.then_some(options.file_offset.saturating_add(progress.files_consumed));

        Self {
            matches: all_matches,
            files_with_matches: result_files.len(),
            files: result_files,
            total_files_searched: progress.total_files_searched,
            total_files: progress.total_files,
            filtered_file_count: progress.filtered_file_count,
            next_file_offset: resume_file_offset.unwrap_or(0),
            resume_file_offset,
            termination: progress.termination,
            regex_fallback_error: None,
        }
    }
}

pub fn has_regex_metacharacters(text: &str) -> bool {
    regex::escape(text) != text
}
