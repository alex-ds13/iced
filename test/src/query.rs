//! Find the widgets a step can target, one record per widget.
//!
//! A widget may report itself to an operation several times, once per kind
//! of candidate (a text input reports a text input and a focusable, a
//! scrollable a scrollable and the container of its content), and two
//! widgets may report the same [`Id`] with the same bounds. A [`Query`]
//! tells them apart by the address of the [`Id`] a widget lends to its
//! calls, taken inside one visit of the tree: every candidate of one widget
//! carries the same borrowed [`Id`], and two widgets never share one. So a
//! widget must pass its own `self.id.as_ref()` to every call it makes.
//!
//! How a step uses it:
//!
//! 1. Scope to the top surface: [`Query::surface_start`] with the id of the
//!    modal frames gives the visit position after the last visible frame.
//! 2. [`Query::unique`] resolves the requested id to exactly one visible
//!    owner in that scope.
//! 3. The step takes its candidate from that owner: [`Owner::point`] for a
//!    click, a press, a hover, or a wheel; [`Owner::focusable`] for a focus
//!    check; [`Owner::scrollable`] for a scroll.
use crate::core::widget::Id;
use crate::core::{Point, Rectangle, Size, Vector};
use crate::selector::Candidate as Reported;

use std::fmt;

/// The widgets with an id found in one visit of a user interface.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Query {
    owners: Vec<Owner>,
}

/// One widget with an id, and every candidate it reported.
#[derive(Debug, Clone, PartialEq)]
pub struct Owner {
    /// The id the widget reported.
    pub id: Id,
    /// The visit position of its first candidate (tree order, base before
    /// overlays).
    pub order: usize,
    /// Its candidates, in visit order.
    pub candidates: Vec<Candidate>,
}

/// One call a widget made to the visiting operation.
#[derive(Debug, Clone, PartialEq)]
pub struct Candidate {
    /// The kind of call.
    pub kind: Kind,
    /// The visit position of the call, counted over every candidate of the
    /// tree, with or without an id.
    pub order: usize,
    /// The layout bounds.
    pub bounds: Rectangle,
    /// The part of the bounds inside every clipping ancestor, in window
    /// coordinates, if any.
    pub visible_bounds: Option<Rectangle>,
    /// Whether a focusable candidate holds the focus.
    pub is_focused: Option<bool>,
    /// The content size and scroll offset of a scrollable candidate.
    pub scroll: Option<(Size, Vector)>,
}

/// The kind of a [`Candidate`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Kind {
    /// A container.
    Container,
    /// A focusable widget.
    Focusable,
    /// A scrollable.
    Scrollable,
    /// A text input.
    TextInput,
    /// Some text.
    Text,
    /// A custom widget.
    Custom,
}

/// Why a step cannot take its target from a [`Query`].
#[derive(Debug, Clone, PartialEq, thiserror::Error)]
pub enum Error {
    /// No visible widget carries the id.
    #[error("no visible widget has the id {id:?}")]
    Missing {
        /// The requested id.
        id: Id,
    },
    /// The only visible widgets with the id lie under the top surface.
    #[error("the widgets with the id {id:?} are covered by the top surface")]
    Covered {
        /// The requested id.
        id: Id,
    },
    /// Several visible widgets carry the id.
    #[error("{count} visible widgets have the id {id:?}")]
    Duplicate {
        /// The requested id.
        id: Id,
        /// How many visible widgets have it.
        count: usize,
    },
    /// The widget has no candidate of the kind the step needs.
    #[error("the widget {id:?} has no {needs} candidate, only {kinds:?}")]
    NoKind {
        /// The id of the widget.
        id: Id,
        /// What the step needs.
        needs: Needs,
        /// The kinds the widget reported.
        kinds: Vec<Kind>,
    },
    /// The widget reported two candidates of the kind the step needs.
    #[error("the widget {id:?} has two {kind:?} candidates: {kinds:?}")]
    Ambiguous {
        /// The id of the widget.
        id: Id,
        /// The kind it reported twice.
        kind: Kind,
        /// The kinds the widget reported.
        kinds: Vec<Kind>,
    },
    /// The candidate the step needs is clipped away.
    #[error("the {kind:?} candidate of the widget {id:?} is not visible")]
    Hidden {
        /// The id of the widget.
        id: Id,
        /// The kind of the candidate.
        kind: Kind,
    },
}

/// What a step needs from a widget.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Needs {
    /// A point to press, hover, or wheel over: the first kind of text input,
    /// scrollable, and container the widget has.
    Point,
    /// A focusable candidate.
    Focus,
    /// A scrollable candidate.
    Scroll,
}

impl fmt::Display for Needs {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Point => "text input, scrollable, or container",
            Self::Focus => "focusable",
            Self::Scroll => "scrollable",
        })
    }
}

/// A candidate with an id, as recorded inside the visit.
#[derive(Debug, Clone)]
pub(crate) struct Found {
    owner: usize,
    id: Id,
    candidate: Candidate,
}

/// Records the candidates with an id of one visit, with their owner.
pub(crate) fn record() -> impl FnMut(Reported<'_>) -> Option<Found> + Send {
    let mut order = 0;

    move |reported| {
        let position = order;
        order += 1;

        let id = reported.id()?;

        let (kind, is_focused, scroll) = match &reported {
            Reported::Container { .. } => (Kind::Container, None, None),
            Reported::Focusable { state, .. } => (Kind::Focusable, Some(state.is_focused()), None),
            Reported::Scrollable {
                content,
                translation,
                ..
            } => (Kind::Scrollable, None, Some((*content, *translation))),
            Reported::TextInput { .. } => (Kind::TextInput, None, None),
            Reported::Text { .. } => (Kind::Text, None, None),
            Reported::Custom { .. } => (Kind::Custom, None, None),
        };

        Some(Found {
            owner: std::ptr::from_ref(id) as usize,
            id: id.clone(),
            candidate: Candidate {
                kind,
                order: position,
                bounds: reported.bounds(),
                visible_bounds: reported.visible_bounds(),
                is_focused,
                scroll,
            },
        })
    }
}

impl Query {
    pub(crate) fn from_found(found: Vec<Found>) -> Self {
        let mut owners: Vec<(usize, Owner)> = Vec::new();

        for found in found {
            match owners.iter_mut().find(|(owner, _)| *owner == found.owner) {
                Some((_, owner)) => owner.candidates.push(found.candidate),
                None => owners.push((
                    found.owner,
                    Owner {
                        id: found.id,
                        order: found.candidate.order,
                        candidates: vec![found.candidate],
                    },
                )),
            }
        }

        Self {
            owners: owners.into_iter().map(|(_, owner)| owner).collect(),
        }
    }

    /// Every widget with an id, in tree order.
    pub fn owners(&self) -> &[Owner] {
        &self.owners
    }

    /// The widgets with the given id, visible or not, in tree order.
    pub fn named(&self, id: &Id) -> impl Iterator<Item = &Owner> + '_ {
        let id = id.clone();

        self.owners.iter().filter(move |owner| owner.id == id)
    }

    /// Where the top surface starts: the visit position of the last visible
    /// widget with the `frame` id, or 0 when there is none, so the whole
    /// tree is the top surface.
    pub fn surface_start(&self, frame: &Id) -> usize {
        self.named(frame)
            .filter(|owner| owner.is_visible())
            .map(|owner| owner.order)
            .last()
            .unwrap_or(0)
    }

    /// The one visible widget with the id at or after the visit position
    /// `from`.
    ///
    /// Two visible widgets there fail, even when their bounds coincide and
    /// even when one of them could not do what the step asks. When none is
    /// there but some lie before `from`, the target is covered.
    pub fn unique(&self, id: &Id, from: usize) -> Result<&Owner, Error> {
        let visible: Vec<&Owner> = self.named(id).filter(|owner| owner.is_visible()).collect();
        let in_scope: Vec<&Owner> = visible
            .iter()
            .copied()
            .filter(|owner| owner.order >= from)
            .collect();

        match in_scope.as_slice() {
            [owner] => Ok(owner),
            [] if visible.is_empty() => Err(Error::Missing { id: id.clone() }),
            [] => Err(Error::Covered { id: id.clone() }),
            owners => Err(Error::Duplicate {
                id: id.clone(),
                count: owners.len(),
            }),
        }
    }
}

impl Owner {
    /// Whether any of its candidates is visible.
    pub fn is_visible(&self) -> bool {
        self.candidates
            .iter()
            .any(|candidate| candidate.visible_bounds.is_some())
    }

    /// The kinds of its candidates, in visit order.
    pub fn kinds(&self) -> Vec<Kind> {
        self.candidates
            .iter()
            .map(|candidate| candidate.kind)
            .collect()
    }

    /// Its only candidate of the given kind.
    pub fn candidate(&self, kind: Kind, needs: Needs) -> Result<&Candidate, Error> {
        let mut found = self
            .candidates
            .iter()
            .filter(|candidate| candidate.kind == kind);

        match (found.next(), found.next()) {
            (Some(candidate), None) => Ok(candidate),
            (None, _) => Err(Error::NoKind {
                id: self.id.clone(),
                needs,
                kinds: self.kinds(),
            }),
            (Some(_), Some(_)) => Err(Error::Ambiguous {
                id: self.id.clone(),
                kind,
                kinds: self.kinds(),
            }),
        }
    }

    /// The visible bounds a coordinate step aims at: from its text input
    /// candidate for a field, its scrollable candidate for a scroller, and
    /// its container candidate otherwise.
    pub fn visible_bounds(&self) -> Result<Rectangle, Error> {
        let kind = [Kind::TextInput, Kind::Scrollable, Kind::Container]
            .into_iter()
            .find(|kind| {
                self.candidates
                    .iter()
                    .any(|candidate| candidate.kind == *kind)
            })
            .ok_or_else(|| Error::NoKind {
                id: self.id.clone(),
                needs: Needs::Point,
                kinds: self.kinds(),
            })?;

        self.candidate(kind, Needs::Point)?
            .visible_bounds
            .ok_or_else(|| Error::Hidden {
                id: self.id.clone(),
                kind,
            })
    }

    /// The point a coordinate step aims at: the center of
    /// [`visible_bounds`](Self::visible_bounds).
    pub fn point(&self) -> Result<Point, Error> {
        self.visible_bounds().map(|bounds| bounds.center())
    }

    /// Its focusable candidate, for a focus check.
    pub fn focusable(&self) -> Result<&Candidate, Error> {
        self.candidate(Kind::Focusable, Needs::Focus)
    }

    /// Its scrollable candidate, for a scroll.
    pub fn scrollable(&self) -> Result<&Candidate, Error> {
        self.candidate(Kind::Scrollable, Needs::Scroll)
    }
}
