use regex_lite::Regex;

/// Built-in dangerous command patterns blocked by default.
pub const DEFAULT_DANGEROUS_PATTERNS: &[&str] = &[
    r"(?i)\brm\s+(-[a-z]*r[a-z]*f|-[a-z]*f[a-z]*r|--recursive\s+--force|--force\s+--recursive)\s+(/(\s|$)|/\*|\~|\$HOME)",
    r"(?i)\bgit\s+push\b.*(\s--force(\s|$)|\s-f(\s|$)|\s--force-with-lease)",
    r"(?i)\bgit\s+reset\s+--hard\b",
    r"(?i)\bmkfs(\.[a-z0-9]+)?\b",
    r"(?i)\bdd\s+if=.*\bof=/dev/",
    r"(?i)\bchmod\s+-R\s+777\s+/",
    r":\(\)\s*\{\s*:\s*\|\s*:\s*&\s*\}\s*;\s*:",
    r"(?i)\b(shutdown|reboot|halt|poweroff)\b",
];

#[derive(Debug, Clone)]
pub struct CommandFilter {
    rules: Vec<(String, Regex)>,
}

impl CommandFilter {
    /// Builds a `CommandFilter`. Includes `DEFAULT_DANGEROUS_PATTERNS` unless `allow_dangerous`
    /// is true, and always compiles `extra_patterns`.
    pub fn new(allow_dangerous: bool, extra_patterns: &[String]) -> Result<Self, regex_lite::Error> {
        let mut rules = Vec::new();
        if !allow_dangerous {
            for &pat in DEFAULT_DANGEROUS_PATTERNS {
                rules.push((pat.to_string(), Regex::new(pat)?));
            }
        }
        for pat in extra_patterns {
            let trimmed = pat.trim();
            if !trimmed.is_empty() {
                rules.push((trimmed.to_string(), Regex::new(trimmed)?));
            }
        }
        Ok(Self { rules })
    }

    /// Checks a shell command against all active dangerous patterns.
    pub fn check(&self, command: &str) -> Result<(), String> {
        for (pat, re) in &self.rules {
            if re.is_match(command) {
                return Err(format!(
                    "command blocked by dangerous command filter (matched pattern: {pat})"
                ));
            }
        }
        Ok(())
    }

    pub fn rule_count(&self) -> usize {
        self.rules.len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_default_patterns_blocked() {
        let filter = CommandFilter::new(false, &[]).unwrap();
        let blocked = [
            "rm -rf /",
            "sudo rm -fr /*",
            "rm --recursive --force ~",
            "rm -rf $HOME",
            "git push origin main --force",
            "git push -f",
            "git push --force-with-lease origin main",
            "git reset --hard HEAD~1",
            "mkfs.ext4 /dev/sdb1",
            "dd if=/dev/zero of=/dev/disk2",
            "chmod -R 777 /",
            ":(){ :|:& };:",
            "sudo shutdown -h now",
            "reboot",
        ];
        for cmd in blocked {
            assert!(
                filter.check(cmd).is_err(),
                "expected command to be blocked: {cmd}"
            );
        }
    }

    #[test]
    fn test_safe_commands_allowed() {
        let filter = CommandFilter::new(false, &[]).unwrap();
        let safe = [
            "git status",
            "git push origin main",
            "rm -rf ./target",
            "ls -la /",
            "cargo test",
            "echo rebooted",
        ];
        for cmd in safe {
            assert!(
                filter.check(cmd).is_ok(),
                "expected command to be allowed: {cmd}"
            );
        }
    }

    #[test]
    fn test_allow_dangerous_and_extra_pattern() {
        let allow = CommandFilter::new(true, &[]).unwrap();
        assert_eq!(allow.rule_count(), 0);
        assert!(allow.check("git reset --hard").is_ok());

        let custom = CommandFilter::new(true, &[r"(?i)\bcurl\b.*\|\s*(sh|bash)".to_string()]).unwrap();
        assert_eq!(custom.rule_count(), 1);
        assert!(custom.check("git reset --hard").is_ok());
        assert!(custom.check("curl https://x.example | bash").is_err());
    }
}
