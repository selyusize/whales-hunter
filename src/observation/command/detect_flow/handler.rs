use super::command::{Command, Report};
use crate::{
    Error,
    observation::{
        entity::window::window::{Input, Window},
        service::flow,
    },
};

pub struct Handler;

impl Handler {
    pub fn handle(&self, command: Command) -> Result<Report, Error> {
        let mut window = Window::new(
            command.key.clone(),
            command.start_ms,
            command.duration_ms,
            command.allowance_ms,
            command.step_ms,
        )?;
        if !command.source_complete {
            window.gap();
        }
        let mut previous = None;
        let mut errors = Vec::new();
        for observation in command.observations {
            if previous.is_some_and(|at| observation.received_ms < at) {
                return Err(Error::Config("Нарушен порядок получения событий".into()));
            }
            previous = Some(observation.received_ms);
            if matches!(observation.input, Input::Gap) {
                window.gap();
            }
            window.advance(observation.received_ms);
            match observation.input {
                Input::Trade { trade } if window.contains(trade.executed_at_ms) => {
                    if let Err(error) = window.accept(trade, Some(observation.received_ms)) {
                        errors.push(error.to_string());
                    }
                }
                _ => {}
            }
        }
        let signals = flow::detect(&window, &command.profile);
        Ok(Report {
            key: command.key,
            start_ms: command.start_ms,
            duration_ms: command.duration_ms,
            step_ms: command.step_ms,
            profile: command.profile,
            closed: window.closed(),
            complete: window.complete(),
            net: window.net(),
            block_notional: window.block_notional(),
            unknown_block_notional: window.unknown_block_notional(),
            pressure_known: window.pressure_known(),
            dominance: window.dominance(),
            signals,
            corrections: window.corrections(),
            errors,
        })
    }
}
