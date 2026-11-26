//! The caret blink switch is process-wide, so it is tested in a process of its
//! own.
use iced_test::Emulator;
use iced_test::core::text::editor;
use iced_test::core::time::{Duration, Instant};
use iced_test::core::window;
use iced_test::core::{Element, Settings, Size, Theme, Widget};
use iced_test::futures::backend::native::thread_pool;
use iced_test::program::Program;
use iced_test::runtime::Task;

use iced_widget::{Column, combo_box, text_editor, text_input};

#[derive(Debug, Clone)]
enum Message {
    Focus(&'static str),
    Typed(String),
    Edited(text_editor::Action),
    Picked,
}

struct State {
    input: String,
    content: text_editor::Content<iced_test::renderer::Renderer>,
    options: combo_box::State<String>,
}

struct App;

impl Program for App {
    type State = State;
    type Message = Message;
    type Theme = Theme;
    type Renderer = iced_test::renderer::Renderer;
    type Executor = thread_pool::Executor;

    fn name() -> &'static str {
        "caret"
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
                input: String::new(),
                content: text_editor::Content::new(),
                options: combo_box::State::new(vec!["one".to_owned()]),
            },
            Task::none(),
        )
    }

    fn update(&self, state: &mut State, message: Message) -> Task<Message> {
        match message {
            Message::Focus(id) => iced_test::runtime::widget::operation::focus(id),
            Message::Typed(value) => {
                state.input = value;
                Task::none()
            }
            Message::Edited(action) => {
                state.content.perform(action);
                Task::none()
            }
            Message::Picked => Task::none(),
        }
    }

    fn view<'a>(
        &self,
        state: &'a State,
        _window: window::Id,
    ) -> impl Widget<Message, Theme, Self::Renderer> + 'a {
        let children: Vec<Element<'a, Message, Theme, Self::Renderer>> = vec![
            text_input("", &state.input)
                .id("input")
                .on_input(Message::Typed)
                ._boxed(),
            text_editor(&state.content)
                .id("editor")
                .on_action(Message::Edited)
                ._boxed(),
            combo_box(&state.options, "", None, |_| Message::Picked)
                .id("combo")
                ._boxed(),
        ];

        Column::with_children(children)
    }
}

fn next_frame(emulator: &mut Emulator<App>, app: &App) -> window::RedrawRequest {
    emulator.redraw(app, Instant::now()).next
}

#[test]
fn a_focused_field_asks_for_caret_frames_only_while_the_caret_blinks() {
    let app = App;
    let mut emulator = Emulator::headless(&app, Size::new(400.0, 300.0));

    emulator
        .settle(&app, &[], Duration::from_secs(10), |emulator, app| {
            let _ = emulator.redraw(app, Instant::now());
        })
        .expect("The emulator settles");

    assert_eq!(next_frame(&mut emulator, &app), window::RedrawRequest::Wait);
    assert!(editor::caret_blink(), "the caret blinks by default");

    for id in ["input", "editor", "combo"] {
        let _ = emulator.send(&app, Message::Focus(id));

        editor::set_caret_blink(true);

        assert!(
            matches!(
                next_frame(&mut emulator, &app),
                window::RedrawRequest::At(_)
            ),
            "a focused {id} asks for the next blink"
        );

        editor::set_caret_blink(false);

        assert_eq!(
            next_frame(&mut emulator, &app),
            window::RedrawRequest::Wait,
            "a focused {id} asks for nothing without the blink"
        );
    }

    editor::set_caret_blink(true);
}
