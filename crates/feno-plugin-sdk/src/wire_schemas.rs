use std::{fs, path::Path};

use anyhow::Result;
use feno_plugin_sdk::{chat::*, events::*};
use schemars::{JsonSchema, SchemaGenerator, schema_for};
use serde_json::{Value, json};

pub fn write_to(directory: &Path) -> Result<()> {
    fs::create_dir_all(directory)?;
    for (name, schema) in schemas() {
        fs::write(
            directory.join(name),
            format!("{}\n", serde_json::to_string_pretty(&schema)?),
        )?;
    }
    Ok(())
}

fn schemas() -> [(&'static str, Value); 3] {
    [
        ("feno-chat-tools.schema.json", chat_tools()),
        (
            "feno-chat-inbound.schema.json",
            schema_for!(InboundChatParams).to_value(),
        ),
        ("sep-3415-events.schema.json", events()),
    ]
}

fn chat_tools() -> Value {
    fn call<T: JsonSchema>(generator: &mut SchemaGenerator, name: &str) -> Value {
        json!({
            "type": "object",
            "required": ["name", "arguments"],
            "properties": {
                "name": {"const": name},
                "arguments": generator.subschema_for::<T>()
            }
        })
    }
    let mut generator = SchemaGenerator::default();
    let branches = [
        call::<UpsertStatusArgs>(&mut generator, TOOL_UPSERT_STATUS),
        call::<PromptApprovalArgs>(&mut generator, TOOL_PROMPT_APPROVAL),
        call::<FinishRunArgs>(&mut generator, TOOL_FINISH_RUN),
        call::<AckInputArgs>(&mut generator, TOOL_ACK_INPUT),
    ];
    generator.subschema_for::<UpsertStatusResult>();
    generator.subschema_for::<MessageIdResult>();
    generator.subschema_for::<FinishRunResult>();
    generator.subschema_for::<AckResult>();
    json!({
        "$schema": "https://json-schema.org/draft/2020-12/schema",
        "title": "FenoCroft ChatOps tools/call params",
        "description": "Reserved feno_chat.* tool arguments; success DTOs are included in $defs.",
        "oneOf": branches,
        "$defs": generator.take_definitions(true),
    })
}

fn events() -> Value {
    fn frame<T: JsonSchema>(generator: &mut SchemaGenerator, method: &str, request: bool) -> Value {
        let mut schema = json!({
            "type": "object",
            "required": ["jsonrpc", "method", "params"],
            "properties": {
                "jsonrpc": {"const": "2.0"},
                "method": {"const": method},
                "params": generator.subschema_for::<T>()
            },
        });
        if request {
            schema["required"]
                .as_array_mut()
                .expect("required fields")
                .push(json!("id"));
            schema["properties"]["id"] = json!({"type": ["integer", "string"]});
        } else {
            schema["not"] = json!({"required": ["id"]});
        }
        schema
    }
    let mut generator = SchemaGenerator::default();
    let branches = [
        frame::<EventsListParams>(&mut generator, METHOD_EVENTS_LIST, true),
        frame::<EventsPollParams>(&mut generator, METHOD_EVENTS_POLL, true),
        frame::<EventsStreamParams>(&mut generator, METHOD_EVENTS_STREAM, true),
        frame::<EventsActiveNotificationParams>(&mut generator, NOTIFICATION_EVENTS_ACTIVE, false),
        frame::<EventsOccurrenceNotificationParams>(
            &mut generator,
            NOTIFICATION_EVENTS_EVENT,
            false,
        ),
    ];
    generator.subschema_for::<EventsListResult>();
    generator.subschema_for::<EventsPollPage>();
    json!({
        "$schema": "https://json-schema.org/draft/2020-12/schema",
        "title": "FenoCroft SEP-3415 requests and notifications",
        "description": "Stdio MCP Events frames; list and poll result DTOs are included in $defs.",
        "oneOf": branches,
        "$defs": generator.take_definitions(true),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn checked_in_schemas_match_wire_types() -> Result<()> {
        let directory = Path::new(env!("CARGO_MANIFEST_DIR")).join("schemas");
        for (name, schema) in schemas() {
            let stored: Value = serde_json::from_slice(&fs::read(directory.join(name))?)?;
            assert_eq!(
                stored, schema,
                "regenerate with cargo run -- emit-wire-schemas schemas"
            );
        }
        Ok(())
    }
}
