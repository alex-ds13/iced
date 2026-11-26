//! The clipboard and the window of a headless emulator.
use iced_test::Emulator;
use iced_test::core::clipboard;
use iced_test::core::keyboard::{self, key};
use iced_test::core::time::{Duration, Instant};
use iced_test::core::window;
use iced_test::core::{Element, Event, Point, Settings, Size, Theme, Widget};
use iced_test::futures::Subscription;
use iced_test::futures::backend::native::thread_pool;
use iced_test::program::Program;
use iced_test::runtime::Task;

use iced_widget::{Column, text_input};

use std::sync::Arc;

const TIMEOUT: Duration = Duration::from_secs(10);
const SIZE: Size = Size::new(400.0, 300.0);

#[derive(Debug, Clone)]
enum Message {
    Focus,
    Typed(String),
    Copy(String),
    Copied(Result<(), clipboard::Error>),
    Paste,
    Pasted(Result<Arc<String>, clipboard::Error>),
    Set(window::Id),
    Get(window::Id),
    Got(Got),
    Resize(window::Id, Size),
    Close(window::Id),
    Closed(window::Id),
    Opened(window::Id),
    Exit,
}

#[derive(Debug, Clone, PartialEq)]
enum Got {
    Size(Size),
    Maximized(bool),
    Minimized(Option<bool>),
    Position(Option<Point>),
    Mode(window::Mode),
    ScaleFactor(f32),
}

#[derive(Default)]
struct State {
    input: String,
    copied: Option<Result<(), clipboard::Error>>,
    pasted: Option<Result<Arc<String>, clipboard::Error>>,
    got: Vec<Got>,
    closed: Option<window::Id>,
    opened: Vec<window::Id>,
}

struct App;

impl Program for App {
    type State = State;
    type Message = Message;
    type Theme = Theme;
    type Renderer = iced_test::renderer::Renderer;
    type Executor = thread_pool::Executor;

    fn name() -> &'static str {
        "shell"
    }

    fn settings(&self) -> Settings {
        Settings::default()
    }

    fn window(&self) -> Option<window::Settings> {
        None
    }

    fn boot(&self) -> (State, Task<Message>) {
        (State::default(), Task::none())
    }

    fn update(&self, state: &mut State, message: Message) -> Task<Message> {
        use iced_test::runtime::window as actions;

        match message {
            Message::Focus => iced_test::runtime::widget::operation::focus("field"),
            Message::Typed(value) => {
                state.input = value;
                Task::none()
            }
            Message::Copy(text) => iced_test::runtime::clipboard::write(text).map(Message::Copied),
            Message::Copied(result) => {
                state.copied = Some(result);
                Task::none()
            }
            Message::Paste => iced_test::runtime::clipboard::read_text().map(Message::Pasted),
            Message::Pasted(result) => {
                state.pasted = Some(result);
                Task::none()
            }
            Message::Set(id) => Task::batch([
                actions::maximize(id, true),
                actions::minimize(id, true),
                actions::move_to(id, Point::new(10.0, 20.0)),
                actions::set_mode(id, window::Mode::Fullscreen),
                actions::set_level(id, window::Level::AlwaysOnTop),
                actions::set_min_size(id, Some(Size::new(100.0, 50.0))),
                actions::set_max_size(id, Some(Size::new(800.0, 600.0))),
                actions::set_resizable(id, false),
                actions::drag(id),
                actions::gain_focus(id),
            ]),
            Message::Get(id) => Task::batch([
                actions::size(id).map(Got::Size),
                actions::is_maximized(id).map(Got::Maximized),
                actions::is_minimized(id).map(Got::Minimized),
                actions::position(id).map(Got::Position),
                actions::mode(id).map(Got::Mode),
                actions::scale_factor(id).map(Got::ScaleFactor),
            ])
            .map(Message::Got),
            Message::Got(got) => {
                state.got.push(got);
                Task::none()
            }
            Message::Resize(id, size) => actions::resize(id, size),
            Message::Close(id) => actions::close(id),
            Message::Closed(id) => {
                state.closed = Some(id);
                Task::none()
            }
            Message::Opened(id) => {
                state.opened.push(id);
                Task::none()
            }
            Message::Exit => iced_test::runtime::exit(),
        }
    }

    fn view<'a>(
        &self,
        state: &'a State,
        _window: window::Id,
    ) -> impl Widget<Message, Theme, Self::Renderer> + 'a {
        let children: Vec<Element<'a, Message, Theme, Self::Renderer>> = vec![
            text_input("", &state.input)
                .id("field")
                .on_input(Message::Typed)
                ._boxed(),
        ];

        Column::with_children(children)
    }

    fn subscription(&self, _state: &State) -> Subscription<Message> {
        Subscription::batch([
            iced_test::runtime::window::close_events().map(Message::Closed),
            iced_test::runtime::window::open_events().map(Message::Opened),
        ])
    }
}

fn draw(emulator: &mut Emulator<App>, app: &App) {
    let _ = emulator.redraw(app, Instant::now());
}

fn settle(emulator: &mut Emulator<App>, app: &App, tasks: &[u64]) {
    emulator
        .settle(app, tasks, TIMEOUT, draw)
        .expect("The emulator settles");
}

fn boot() -> (App, Emulator<App>) {
    let app = App;
    let mut emulator = Emulator::headless(&app, SIZE);
    settle(&mut emulator, &app, &[]);

    (app, emulator)
}

fn command(character: &str) -> Event {
    let key = keyboard::Key::Character(character.into());

    Event::Keyboard(keyboard::Event::KeyPressed {
        key: key.clone(),
        modified_key: key,
        physical_key: key::Physical::Unidentified(key::NativeCode::Unidentified),
        location: keyboard::Location::Standard,
        modifiers: keyboard::Modifiers::COMMAND,
        text: None,
        repeat: false,
    })
}

#[test]
fn a_paste_keeps_its_input_fence_open_until_the_edit_is_drawn() {
    let (app, mut emulator) = boot();

    let _ = emulator.send(&app, Message::Focus);
    settle(&mut emulator, &app, &[]);

    emulator.clipboard_mut().set_text("pasted");

    let _ = emulator.dispatch(&app, command("v"));

    assert_eq!(emulator.state().input, "");
    assert_eq!(emulator.queued(), 1);

    let mut frames = Vec::new();

    emulator
        .settle(&app, &[], TIMEOUT, |emulator, app| {
            frames.push(emulator.state().input.clone());
            draw(emulator, app);
        })
        .expect("The emulator settles");

    assert_eq!(emulator.state().input, "pasted");
    assert_eq!(frames.first().map(String::as_str), Some(""));
    assert_eq!(frames.last().map(String::as_str), Some("pasted"));
}

#[test]
fn a_copy_from_a_field_reaches_the_clipboard() {
    let (app, mut emulator) = boot();

    let _ = emulator.send(&app, Message::Focus);
    let _ = emulator.send(&app, Message::Typed("copied".to_owned()));
    settle(&mut emulator, &app, &[]);

    let _ = emulator.dispatch(&app, command("a"));
    settle(&mut emulator, &app, &[]);

    let _ = emulator.dispatch(&app, command("c"));
    settle(&mut emulator, &app, &[]);

    assert_eq!(emulator.clipboard().text(), Some("copied"));
}

#[test]
fn a_task_writes_and_reads_the_clipboard() {
    let (app, mut emulator) = boot();

    let id = emulator.send(&app, Message::Copy("written".to_owned()));
    settle(&mut emulator, &app, &[id]);

    assert_eq!(emulator.state().copied, Some(Ok(())));
    assert_eq!(emulator.clipboard().text(), Some("written"));

    emulator.clipboard_mut().set_text("set by the test");

    let id = emulator.send(&app, Message::Paste);
    settle(&mut emulator, &app, &[id]);

    assert_eq!(
        emulator.state().pasted,
        Some(Ok(Arc::new("set by the test".to_owned())))
    );

    emulator.clipboard_mut().clear();

    let id = emulator.send(&app, Message::Paste);
    settle(&mut emulator, &app, &[id]);

    assert_eq!(
        emulator.state().pasted,
        Some(Err(clipboard::Error::ContentNotAvailable))
    );
}

#[test]
fn window_setters_change_the_emulated_window_and_getters_answer_from_it() {
    let (app, mut emulator) = boot();
    let window = emulator.window_id();

    let _ = emulator.send(&app, Message::Set(window));

    let state = emulator.window_state();

    assert!(state.is_maximized);
    assert_eq!(state.is_minimized, Some(true));
    assert_eq!(state.position, Point::new(10.0, 20.0));
    assert_eq!(state.mode, window::Mode::Fullscreen);
    assert_eq!(state.level, window::Level::AlwaysOnTop);
    assert_eq!(state.min_size, Some(Size::new(100.0, 50.0)));
    assert_eq!(state.max_size, Some(Size::new(800.0, 600.0)));
    assert!(!state.is_resizable);
    assert_eq!(state.requests, ["drag", "gain_focus"]);

    let id = emulator.send(&app, Message::Get(window));
    settle(&mut emulator, &app, &[id]);

    let mut got = emulator.state().got.clone();
    got.sort_by_key(|got| format!("{got:?}"));

    let mut expected = vec![
        Got::Size(SIZE),
        Got::Maximized(true),
        Got::Minimized(Some(true)),
        Got::Position(Some(Point::new(10.0, 20.0))),
        Got::Mode(window::Mode::Fullscreen),
        Got::ScaleFactor(1.0),
    ];
    expected.sort_by_key(|got| format!("{got:?}"));

    assert_eq!(got, expected);
}

#[test]
fn a_resize_lands_as_a_resized_event_of_its_dispatch() {
    let (app, mut emulator) = boot();
    let window = emulator.window_id();
    let size = Size::new(320.0, 240.0);

    let id = emulator.send(&app, Message::Resize(window, size));

    assert_eq!(emulator.size(), SIZE);
    assert_eq!(emulator.outstanding(&[]).follow_ups, []);
    assert_eq!(emulator.queued(), 1);

    settle(&mut emulator, &app, &[id]);

    assert_eq!(emulator.size(), size);
}

#[test]
fn close_and_exit_set_their_flags() {
    let (app, mut emulator) = boot();
    let window = emulator.window_id();

    assert!(!emulator.window_state().is_closed);
    assert!(!emulator.window_state().has_exited);

    let _ = emulator.send(&app, Message::Close(window));
    settle(&mut emulator, &app, &[]);

    assert!(emulator.window_state().is_closed);
    assert_eq!(emulator.state().closed, Some(window));

    let _ = emulator.send(&app, Message::Exit);

    assert!(emulator.window_state().has_exited);
}

#[test]
fn the_window_reports_it_opened_once_after_boot() {
    let (_app, emulator) = boot();

    assert_eq!(emulator.state().opened, [emulator.window_id()]);
}
