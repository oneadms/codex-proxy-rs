alter table runtime_settings
    add column codex_system_prompt_enabled boolean not null default true,
    add column codex_system_prompt_mode text not null default 'adaptive'
        check (codex_system_prompt_mode in ('adaptive', 'force'));
