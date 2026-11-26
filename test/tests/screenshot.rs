//! A panic inside the emulator leaves it usable for a failure screenshot.
use iced_test::Emulator;
use iced_test::core::keyboard::{self, key};
use iced_test::core::layout;
use iced_test::core::mouse;
use iced_test::core::renderer;
use iced_test::core::time::{Duration, Instant};
use iced_test::core::widget::{self, Tree};
use iced_test::core::window;
use iced_test::core::{
    Element, Event, Layout, Length, Rectangle, Settings, Shell, Size, Theme, Widget,
};
use iced_test::futures::backend::native::thread_pool;
use iced_test::program::Program;
use iced_test::runtime::Task;

use iced_widget::{Column, text};

use std::panic::{self, AssertUnwindSafe};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

const SIZE: Size = Size::new(200.0, 100.0);

#[derive(Debug, Clone)]
enum Message {}

#[derive(Clone, Default)]
struct Fuses {
    draw: Arc<AtomicBool>,
    update: Arc<AtomicBool>,
}

struct App(Fuses);

/// Panics in `draw` or on a key press while its fuse is lit.
struct Bomb(Fuses);

impl widget::Meta for Bomb {}

impl<Renderer> Widget<Message, Theme, Renderer> for Bomb
where
    Renderer: iced_test::core::Renderer,
{
    fn size(&self) -> Size<Length> {
        Size::new(Length::Fixed(10.0), Length::Fixed(10.0))
    }

    fn layout(&mut self, tree: &mut Tree, _renderer: &Renderer, limits: &layout::Limits) {
        tree.size = layout::atomic(limits, Length::Fixed(10.0), Length::Fixed(10.0));
    }

    fn draw(
        &self,
        _tree: &Tree,
        _renderer: &mut Renderer,
        _theme: &Theme,
        _style: &renderer::Style,
        _layout: Layout,
        _cursor: mouse::Cursor,
        _viewport: &Rectangle,
    ) {
        assert!(
            !self.0.draw.load(Ordering::SeqCst),
            "the bomb went off in draw"
        );
    }

    fn update(
        &mut self,
        _tree: &mut Tree,
        event: &Event,
        _layout: Layout,
        _cursor: mouse::Cursor,
        _renderer: &Renderer,
        _shell: &mut Shell<'_, Message>,
        _viewport: &Rectangle,
    ) {
        if let Event::Keyboard(_) = event {
            assert!(
                !self.0.update.load(Ordering::SeqCst),
                "the bomb went off in update"
            );
        }
    }
}

impl Program for App {
    type State = ();
    type Message = Message;
    type Theme = Theme;
    type Renderer = iced_test::renderer::Renderer;
    type Executor = thread_pool::Executor;

    fn name() -> &'static str {
        "screenshot"
    }

    fn settings(&self) -> Settings {
        Settings::default()
    }

    fn window(&self) -> Option<window::Settings> {
        None
    }

    fn boot(&self) -> ((), Task<Message>) {
        ((), Task::none())
    }

    fn update(&self, _state: &mut (), message: Message) -> Task<Message> {
        match message {}
    }

    fn view<'a>(
        &self,
        _state: &'a (),
        _window: window::Id,
    ) -> impl Widget<Message, Theme, Self::Renderer> + 'a {
        let children: Vec<Element<'a, Message, Theme, Self::Renderer>> =
            vec![text("Bomb")._boxed(), Bomb(self.0.clone())._boxed()];

        Column::with_children(children)
    }
}

fn boot() -> (App, Emulator<App>) {
    let app = App(Fuses::default());
    let mut emulator = Emulator::headless(&app, SIZE);

    emulator
        .settle(&app, &[], Duration::from_secs(10), |emulator, app| {
            let _ = emulator.redraw(app, Instant::now());
        })
        .expect("The emulator settles");

    (app, emulator)
}

fn key_press() -> Event {
    let key = keyboard::Key::Character("a".into());

    Event::Keyboard(keyboard::Event::KeyPressed {
        key: key.clone(),
        modified_key: key,
        physical_key: key::Physical::Unidentified(key::NativeCode::Unidentified),
        location: keyboard::Location::Standard,
        modifiers: keyboard::Modifiers::default(),
        text: Some("a".into()),
        repeat: false,
    })
}

fn assert_screenshot(screenshot: &window::Screenshot) {
    assert_eq!(screenshot.size, iced_test::core::Size::new(200, 100));
    assert_eq!(screenshot.rgba.len(), 200 * 100 * 4);
}

#[test]
fn a_screenshot_after_a_panic_in_a_redraw_works() {
    let (app, mut emulator) = boot();

    app.0.draw.store(true, Ordering::SeqCst);

    let panicked = panic::catch_unwind(AssertUnwindSafe(|| {
        let _ = emulator.redraw(&app, Instant::now());
    }));

    assert!(panicked.is_err());
    assert!(emulator.try_screenshot(&app, &Theme::Light, 1.0).is_none());

    app.0.draw.store(false, Ordering::SeqCst);

    assert_screenshot(&emulator.screenshot(&app, &Theme::Light, 1.0));

    let _ = emulator.redraw(&app, Instant::now());
}

#[test]
fn a_screenshot_after_a_panic_in_a_dispatch_works() {
    let (app, mut emulator) = boot();

    app.0.update.store(true, Ordering::SeqCst);

    let panicked = panic::catch_unwind(AssertUnwindSafe(|| {
        let _ = emulator.dispatch(&app, key_press());
    }));

    assert!(panicked.is_err());

    let screenshot = emulator
        .try_screenshot(&app, &Theme::Light, 1.0)
        .expect("The screenshot is taken");

    assert_screenshot(&screenshot);

    app.0.update.store(false, Ordering::SeqCst);

    let _ = emulator.dispatch(&app, key_press());
    let _ = emulator.query(&app);
}
