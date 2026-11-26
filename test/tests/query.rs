//! A query gives one record per widget, told apart by the `Id` each widget
//! lends to its operation calls.
use iced_test::Emulator;
use iced_test::core::time::{Duration, Instant};
use iced_test::core::widget::Id;
use iced_test::core::window;
use iced_test::core::{Animation, Element, Event, Length, Settings, Size, Theme, Widget, mouse};
use iced_test::futures::backend::native::thread_pool;
use iced_test::program::Program;
use iced_test::query::{Error, Kind};
use iced_test::runtime::Task;

use iced_widget::{
    Column, Stack, button, combo_box, container, scrollable, space, text, text_editor, text_input,
    transition,
};

const TIMEOUT: Duration = Duration::from_secs(10);

#[derive(Debug, Clone)]
enum Message {
    Typed(String),
    Edited(text_editor::Action),
    Picked,
    Pressed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Layout {
    Pins,
    StackedInputs,
    SharedEditors,
    TransitionAndContainer,
    TwoScrollables,
    Covered,
}

struct State {
    layout: Layout,
    input: String,
    content: text_editor::Content<iced_test::renderer::Renderer>,
    options: combo_box::State<String>,
}

struct App(Layout);

type Item<'a> = Element<'a, Message, Theme, iced_test::renderer::Renderer>;

fn input(state: &State) -> Item<'_> {
    text_input("", &state.input)
        .id("input")
        .on_input(Message::Typed)
        .width(200)
        ._boxed()
}

fn editor<'a>(state: &'a State, id: &'static str) -> Item<'a> {
    text_editor(&state.content)
        .id(id)
        .on_action(Message::Edited)
        .height(40)
        ._boxed()
}

fn lines<'a>(id: &'static str) -> Item<'a> {
    let lines: Vec<Item<'a>> = (0..30)
        .map(|line| text(format!("Line {line}"))._boxed())
        .collect();

    scrollable(Column::with_children(lines))
        .id(id)
        .height(80)
        ._boxed()
}

fn fixed<'a>() -> Item<'a> {
    space().width(100).height(30)._boxed()
}

fn animated<'a>(id: &'static str) -> Item<'a> {
    transition(0.0_f32, || Animation::new(0.0_f32), |_, _| fixed())
        .id(id)
        ._boxed()
}

impl Program for App {
    type State = State;
    type Message = Message;
    type Theme = Theme;
    type Renderer = iced_test::renderer::Renderer;
    type Executor = thread_pool::Executor;

    fn name() -> &'static str {
        "query"
    }

    fn settings(&self) -> Settings {
        Settings::default()
    }

    fn window(&self) -> Option<window::Settings> {
        None
    }

    fn boot(&self) -> (State, Task<Message>) {
        (
            State {
                layout: self.0,
                input: String::new(),
                content: text_editor::Content::new(),
                options: combo_box::State::new(vec!["one".to_owned()]),
            },
            Task::none(),
        )
    }

    fn update(&self, state: &mut State, message: Message) -> Task<Message> {
        match message {
            Message::Typed(value) => state.input = value,
            Message::Edited(action) => state.content.perform(action),
            Message::Picked | Message::Pressed => {}
        }

        Task::none()
    }

    fn view<'a>(
        &self,
        state: &'a State,
        _window: window::Id,
    ) -> impl Widget<Message, Theme, Self::Renderer> + 'a {
        let children: Vec<Item<'a>> = match state.layout {
            Layout::Pins => vec![
                input(state),
                editor(state, "editor"),
                combo_box(&state.options, "", None, |_| Message::Picked)
                    .id("combo")
                    .width(200)
                    ._boxed(),
                lines("scroll"),
                container(text("Boxed")).id("box")._boxed(),
                button(text("Go"))
                    .id("button")
                    .on_press(Message::Pressed)
                    ._boxed(),
                animated("transition"),
            ],
            Layout::StackedInputs => {
                vec![Stack::with_children(vec![input(state), input(state)])._boxed()]
            }
            Layout::SharedEditors => vec![
                Stack::with_children(vec![editor(state, "editor"), editor(state, "editor")])
                    ._boxed(),
            ],
            Layout::TransitionAndContainer => vec![
                Stack::with_children(vec![
                    animated("same"),
                    container(fixed()).id("same")._boxed(),
                ])
                ._boxed(),
            ],
            Layout::TwoScrollables => vec![lines("scroll"), lines("scroll")],
            Layout::Covered => vec![
                Stack::with_children(vec![
                    button(text("Under"))
                        .id("under")
                        .on_press(Message::Pressed)
                        ._boxed(),
                    container(button(text("Over")).id("over").on_press(Message::Pressed))
                        .id("frame")
                        .width(Length::Fill)
                        .height(Length::Fill)
                        ._boxed(),
                ])
                ._boxed(),
            ],
        };

        Column::with_children(children)
    }
}

fn draw(emulator: &mut Emulator<App>, app: &App) {
    let _ = emulator.redraw(app, Instant::now());
}

fn boot(layout: Layout) -> (App, Emulator<App>) {
    let app = App(layout);
    let mut emulator = Emulator::headless(&app, Size::new(400.0, 600.0));

    emulator
        .settle(&app, &[], TIMEOUT, draw)
        .expect("The emulator settles");

    (app, emulator)
}

fn settle(emulator: &mut Emulator<App>, app: &App) {
    emulator
        .settle(app, &[], TIMEOUT, draw)
        .expect("The emulator settles");
}

fn kinds(emulator: &mut Emulator<App>, app: &App, id: &'static str) -> Vec<Kind> {
    emulator
        .query(app)
        .unique(&Id::new(id), 0)
        .expect("One widget has the id")
        .kinds()
}

#[test]
fn every_pinned_widget_lends_its_own_id_to_all_its_calls() {
    let (app, mut emulator) = boot(Layout::Pins);

    assert_eq!(
        kinds(&mut emulator, &app, "input"),
        [Kind::TextInput, Kind::Focusable]
    );
    assert_eq!(
        kinds(&mut emulator, &app, "editor"),
        [Kind::Focusable, Kind::TextInput]
    );
    assert_eq!(
        kinds(&mut emulator, &app, "combo"),
        [Kind::Focusable, Kind::TextInput]
    );
    assert_eq!(
        kinds(&mut emulator, &app, "scroll"),
        [Kind::Scrollable, Kind::Container]
    );
    assert_eq!(kinds(&mut emulator, &app, "box"), [Kind::Container]);
    assert_eq!(kinds(&mut emulator, &app, "button"), [Kind::Container]);
    assert_eq!(kinds(&mut emulator, &app, "transition"), [Kind::Custom]);
}

#[test]
fn a_step_takes_the_candidate_of_the_kind_it_needs() {
    let (app, mut emulator) = boot(Layout::Pins);
    let query = emulator.query(&app);

    let input = query.unique(&Id::new("input"), 0).unwrap();
    let scroll = query.unique(&Id::new("scroll"), 0).unwrap();
    let transition = query.unique(&Id::new("transition"), 0).unwrap();

    assert_eq!(
        input.visible_bounds(),
        Ok(input
            .candidate(Kind::TextInput, iced_test::query::Needs::Point)
            .unwrap()
            .bounds)
    );
    assert_eq!(
        scroll.visible_bounds().unwrap(),
        scroll.scrollable().unwrap().visible_bounds.unwrap()
    );
    assert_eq!(input.focusable().unwrap().is_focused, Some(false));
    assert!(matches!(
        transition.focusable(),
        Err(Error::NoKind { kinds, .. }) if kinds == [Kind::Custom]
    ));
    assert!(matches!(
        transition.point(),
        Err(Error::NoKind { kinds, .. }) if kinds == [Kind::Custom]
    ));
}

fn assert_duplicate(layout: Layout, id: &'static str) {
    let (app, mut emulator) = boot(layout);
    let query = emulator.query(&app);
    let owners: Vec<_> = query.named(&Id::new(id)).collect();

    assert_eq!(owners.len(), 2);
    assert_eq!(
        owners[0].candidates[0].bounds,
        owners[1].candidates[0].bounds
    );
    assert_eq!(
        query.unique(&Id::new(id), 0),
        Err(Error::Duplicate {
            id: Id::new(id),
            count: 2
        })
    );
}

#[test]
fn two_coincident_text_inputs_with_one_id_fail() {
    assert_duplicate(Layout::StackedInputs, "input");
}

#[test]
fn two_coincident_text_editors_sharing_one_content_fail() {
    assert_duplicate(Layout::SharedEditors, "editor");
}

#[test]
fn a_transition_and_a_container_with_one_id_and_equal_bounds_fail() {
    assert_duplicate(Layout::TransitionAndContainer, "same");
}

#[test]
fn two_scrollables_with_one_id_fail() {
    let (app, mut emulator) = boot(Layout::TwoScrollables);

    assert_eq!(
        emulator.query(&app).unique(&Id::new("scroll"), 0),
        Err(Error::Duplicate {
            id: Id::new("scroll"),
            count: 2
        })
    );
}

#[test]
fn a_target_under_the_top_surface_is_covered() {
    let (app, mut emulator) = boot(Layout::Covered);
    let query = emulator.query(&app);
    let surface = query.surface_start(&Id::new("frame"));

    assert!(surface > 0);
    assert!(query.unique(&Id::new("over"), surface).is_ok());
    assert_eq!(
        query.unique(&Id::new("under"), surface),
        Err(Error::Covered {
            id: Id::new("under")
        })
    );
    assert_eq!(
        query.unique(&Id::new("missing"), surface),
        Err(Error::Missing {
            id: Id::new("missing")
        })
    );
}

#[test]
fn pressing_a_field_by_id_focuses_it() {
    let (app, mut emulator) = boot(Layout::Pins);

    let point = emulator
        .query(&app)
        .unique(&Id::new("input"), 0)
        .and_then(iced_test::query::Owner::point)
        .expect("The field has a point");

    for event in [
        mouse::Event::CursorMoved { position: point },
        mouse::Event::ButtonPressed(mouse::Button::Left),
        mouse::Event::ButtonReleased(mouse::Button::Left),
    ] {
        let _ = emulator.dispatch(&app, Event::Mouse(event));
        settle(&mut emulator, &app);
    }

    let query = emulator.query(&app);
    let input = query.unique(&Id::new("input"), 0).unwrap();

    assert_eq!(input.focusable().unwrap().is_focused, Some(true));
}

#[test]
fn a_wheel_over_a_scrollable_by_id_scrolls_it() {
    let (app, mut emulator) = boot(Layout::Pins);
    let id = Id::new("scroll");

    let (point, before) = {
        let query = emulator.query(&app);
        let scroll = query.unique(&id, 0).unwrap();

        (scroll.point().unwrap(), scroll.scrollable().unwrap().scroll)
    };

    for event in [
        mouse::Event::CursorMoved { position: point },
        mouse::Event::WheelScrolled {
            delta: mouse::ScrollDelta::Lines { x: 0.0, y: -3.0 },
        },
    ] {
        let _ = emulator.dispatch(&app, Event::Mouse(event));
        settle(&mut emulator, &app);
    }

    let query = emulator.query(&app);
    let after = query.unique(&id, 0).unwrap().scrollable().unwrap().scroll;

    let (_, before) = before.unwrap();
    let (_, after) = after.unwrap();

    assert_eq!(before.y, 0.0);
    assert!(after.y > 0.0, "the scrollable moved to {after:?}");
}
