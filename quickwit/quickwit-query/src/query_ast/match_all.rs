// Copyright 2021-Present Datadog, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::convert::Infallible;

use super::{BoolQuery, FieldPresenceQuery, QueryAst, QueryAstTransformer};

/// Replaces the exists queries on fields present in every document with `MatchAll`.
///
/// Exists queries need to read the field's fast field column or the field presence postings,
/// `MatchAll` needs nothing. A count request whose query matches all documents is answered from
/// the split metadata alone, see [`QueryAst::matches_all_docs`].
///
/// Returns the query, and whether an exists query was replaced.
pub fn rewrite_always_present_fields(
    query_ast: QueryAst,
    is_always_present: impl Fn(&str) -> bool,
) -> (QueryAst, bool) {
    let mut rewriter = AlwaysPresentFieldsRewriter {
        is_always_present,
        rewritten: false,
    };
    let Ok(Some(rewritten_query_ast)) = rewriter.transform(query_ast) else {
        unreachable!("the rewriter never fails nor removes the root");
    };
    (rewritten_query_ast, rewriter.rewritten)
}

struct AlwaysPresentFieldsRewriter<F> {
    is_always_present: F,
    rewritten: bool,
}

impl<F: Fn(&str) -> bool> QueryAstTransformer for AlwaysPresentFieldsRewriter<F> {
    type Err = Infallible;

    fn transform_exists(
        &mut self,
        exists_query: FieldPresenceQuery,
    ) -> Result<Option<QueryAst>, Infallible> {
        // Never return `None`: removing a `should` clause would change the query's meaning.
        if (self.is_always_present)(&exists_query.field) {
            self.rewritten = true;
            Ok(Some(QueryAst::MatchAll))
        } else {
            Ok(Some(exists_query.into()))
        }
    }
}

impl QueryAst {
    /// Returns true if the query matches all the documents. Scores are not considered.
    ///
    /// This may return false for some queries matching all the documents.
    pub fn matches_all_docs(&self) -> bool {
        match self {
            QueryAst::MatchAll => true,
            QueryAst::Bool(bool_query) => bool_query.matches_all_docs(),
            QueryAst::Boost { underlying, .. } => underlying.matches_all_docs(),
            QueryAst::Cache(cache_node) => cache_node.inner.matches_all_docs(),
            _ => false,
        }
    }
}

impl BoolQuery {
    fn matches_all_docs(&self) -> bool {
        if !self.must_not.is_empty() || self.minimum_should_match.unwrap_or(0) > 0 {
            return false;
        }
        if !self
            .must
            .iter()
            .chain(&self.filter)
            .all(QueryAst::matches_all_docs)
        {
            return false;
        }
        // `should` clauses are only required when there is no `must` or `filter` clause.
        if self.must.is_empty() && self.filter.is_empty() && !self.should.is_empty() {
            return self.should.iter().any(QueryAst::matches_all_docs);
        }
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::query_ast::{CacheNode, TermQuery, qast_helper};

    fn exists(field: &str) -> QueryAst {
        FieldPresenceQuery {
            field: field.to_string(),
        }
        .into()
    }

    fn term(field: &str) -> QueryAst {
        TermQuery {
            field: field.to_string(),
            value: "value".to_string(),
        }
        .into()
    }

    fn rewrite(query_ast: QueryAst) -> (QueryAst, bool) {
        rewrite_always_present_fields(query_ast, |field| field == "present" || field == "a\\.b")
    }

    #[test]
    fn test_rewrite_exists_query() {
        assert_eq!(rewrite(exists("present")), (QueryAst::MatchAll, true));
        assert_eq!(rewrite(exists("a\\.b")), (QueryAst::MatchAll, true));
        assert_eq!(rewrite(exists("other")), (exists("other"), false));
        assert_eq!(rewrite(QueryAst::MatchAll), (QueryAst::MatchAll, false));

        assert_eq!(rewrite(qast_helper("present:*", &[])).0, QueryAst::MatchAll);
        assert_eq!(rewrite(qast_helper("a\\.b:*", &[])).0, QueryAst::MatchAll);

        // Clauses are replaced, not removed.
        let query_ast = BoolQuery {
            should: vec![exists("present"), term("other")],
            must_not: vec![exists("present")],
            ..Default::default()
        };
        let expected = BoolQuery {
            should: vec![QueryAst::MatchAll, term("other")],
            must_not: vec![QueryAst::MatchAll],
            ..Default::default()
        };
        assert_eq!(rewrite(query_ast.into()), (expected.into(), true));
    }

    fn bool_query(must: Vec<QueryAst>, should: Vec<QueryAst>, filter: Vec<QueryAst>) -> QueryAst {
        BoolQuery {
            must,
            should,
            filter,
            ..Default::default()
        }
        .into()
    }

    #[test]
    fn test_matches_all_docs() {
        let all = || QueryAst::MatchAll;
        assert!(all().matches_all_docs());
        assert!(!term("f").matches_all_docs());
        assert!(!QueryAst::MatchNone.matches_all_docs());
        assert!(
            all()
                .boost(Some(2.0.try_into().unwrap()))
                .matches_all_docs()
        );
        assert!(QueryAst::Cache(CacheNode::new(all())).matches_all_docs());

        assert!(BoolQuery::default().matches_all_docs());
        assert!(bool_query(vec![all(), all()], Vec::new(), vec![all()]).matches_all_docs());
        assert!(!bool_query(vec![all(), term("f")], Vec::new(), Vec::new()).matches_all_docs());
        assert!(!bool_query(vec![all()], Vec::new(), vec![term("f")]).matches_all_docs());
        // Nested queries.
        let nested = bool_query(Vec::new(), Vec::new(), vec![all()]);
        assert!(bool_query(vec![nested], Vec::new(), Vec::new()).matches_all_docs());

        // Should clauses are optional with a must or filter clause, required otherwise.
        assert!(bool_query(vec![all()], vec![term("f")], Vec::new()).matches_all_docs());
        assert!(bool_query(Vec::new(), vec![term("f")], vec![all()]).matches_all_docs());
        assert!(!bool_query(Vec::new(), vec![term("f")], Vec::new()).matches_all_docs());
        assert!(bool_query(Vec::new(), vec![term("f"), all()], Vec::new()).matches_all_docs());

        let with_must_not = BoolQuery {
            must: vec![all()],
            must_not: vec![term("f")],
            ..Default::default()
        };
        assert!(!with_must_not.matches_all_docs());
        let with_minimum_should_match = BoolQuery {
            must: vec![all()],
            should: vec![all()],
            minimum_should_match: Some(1),
            ..Default::default()
        };
        assert!(!with_minimum_should_match.matches_all_docs());
    }
}
