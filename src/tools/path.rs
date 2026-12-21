//! 工作区路径安全校验：所有文件工具只能访问当前工作目录内部。

use std::ffi::OsString;
use std::io::ErrorKind;
use std::path::{Component, Path, PathBuf};

use super::ToolError;

/// 把根目录规范化为绝对规范路径（解析符号链接）。
pub fn canonical_root(root: &Path) -> Result<PathBuf, ToolError> {
    root.canonicalize()
        .map_err(|err| ToolError::Io(format!("无法解析工作目录 {}：{err}", root.display())))
}

/// 解析工具参数中的相对路径，并保证最终路径不会越出工作目录。
///
/// 规则：
/// - 拒绝绝对路径（盘符路径、UNC、以 `/` 或 `\` 开头的路径）；
/// - 拒绝任何 `..` 路径段（同时检查 `/` 与 `\` 分隔符，跨平台一致）；
/// - 沿路径逐段检查符号链接：链接可解析且目标仍位于工作目录内才放行，
///   失效链接或指向目录外的链接一律拒绝；
/// - 允许尚不存在的路径段（用于 write_file 创建新文件），但已存在的前缀必须合法。
///
/// `root` 必须是已经规范化（canonicalize）过的绝对路径。
pub fn resolve_path(root: &Path, raw: &str) -> Result<PathBuf, ToolError> {
    if raw.trim().is_empty() {
        return Err(ToolError::InvalidArgs("路径不能为空".to_string()));
    }
    if raw.contains('\0') {
        return Err(ToolError::PathEscape("路径包含非法空字符".to_string()));
    }
    if raw.split(['/', '\\']).any(|segment| segment == "..") {
        return Err(ToolError::PathEscape(format!("路径不允许包含 '..'：{raw}")));
    }
    let parsed = Path::new(raw);
    if parsed.is_absolute() {
        return Err(ToolError::PathEscape(format!(
            "不允许使用绝对路径：{raw}（请使用相对于工作目录的路径）"
        )));
    }
    let parts = collect_normal_parts(parsed, raw)?;
    let mut current = root.to_path_buf();
    for (index, part) in parts.iter().enumerate() {
        current.push(part);
        match std::fs::symlink_metadata(&current) {
            Ok(meta) => {
                if meta.file_type().is_symlink() {
                    current = resolve_symlink(root, &current)?;
                }
            }
            Err(err) if err.kind() == ErrorKind::NotFound => {
                for rest in &parts[index + 1..] {
                    current.push(rest);
                }
                break;
            }
            Err(err) => {
                return Err(ToolError::Io(format!(
                    "无法访问路径 {}：{err}",
                    current.display()
                )));
            }
        }
    }
    if !current.starts_with(root) {
        return Err(ToolError::PathEscape(format!("路径越出工作目录：{raw}")));
    }
    Ok(current)
}

fn collect_normal_parts(parsed: &Path, raw: &str) -> Result<Vec<OsString>, ToolError> {
    let mut parts = Vec::new();
    for component in parsed.components() {
        match component {
            Component::CurDir => {}
            Component::Normal(part) => parts.push(part.to_os_string()),
            Component::ParentDir => {
                return Err(ToolError::PathEscape(format!("路径不允许包含 '..'：{raw}")));
            }
            Component::RootDir | Component::Prefix(_) => {
                return Err(ToolError::PathEscape(format!(
                    "不允许使用绝对路径：{raw}（请使用相对于工作目录的路径）"
                )));
            }
        }
    }
    Ok(parts)
}

fn resolve_symlink(root: &Path, link: &Path) -> Result<PathBuf, ToolError> {
    let target = link.canonicalize().map_err(|_| {
        ToolError::PathEscape(format!("路径包含失效的符号链接：{}", link.display()))
    })?;
    if !target.starts_with(root) {
        return Err(ToolError::PathEscape(format!(
            "路径通过符号链接指向工作目录之外：{}",
            link.display()
        )));
    }
    Ok(target)
}

/// 生成用于展示的工作目录相对路径（统一使用 `/` 分隔）。
pub fn relative_display(root: &Path, path: &Path) -> String {
    match path.strip_prefix(root) {
        Ok(relative) if !relative.as_os_str().is_empty() => {
            relative.to_string_lossy().replace('\\', "/")
        }
        _ => ".".to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;

    fn setup() -> (tempfile::TempDir, PathBuf) {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().canonicalize().unwrap();
        (dir, root)
    }

    #[test]
    fn test_resolve_path_accepts_relative_inside_root() {
        let (_dir, root) = setup();
        let resolved = resolve_path(&root, "src/新建 文件.rs").unwrap();
        assert_eq!(resolved, root.join("src").join("新建 文件.rs"));
        assert_eq!(resolve_path(&root, ".").unwrap(), root);
    }

    #[test]
    fn test_resolve_path_rejects_parent_and_absolute_paths() {
        let (_dir, root) = setup();
        assert!(matches!(
            resolve_path(&root, "../secret.txt"),
            Err(ToolError::PathEscape(_))
        ));
        assert!(matches!(
            resolve_path(&root, "a/../../b"),
            Err(ToolError::PathEscape(_))
        ));
        assert!(matches!(
            resolve_path(&root, r"a\..\b"),
            Err(ToolError::PathEscape(_))
        ));
        let absolute = root.join("a.txt");
        assert!(matches!(
            resolve_path(&root, absolute.to_str().unwrap()),
            Err(ToolError::PathEscape(_))
        ));
    }

    #[test]
    fn test_resolve_path_rejects_symlink_escape_when_supported() {
        let (_dir, root) = setup();
        let outside = tempfile::tempdir().unwrap();
        let outside_file = outside.path().join("secret.txt");
        fs::write(&outside_file, "secret").unwrap();
        let link = root.join("escape");
        if try_symlink(&outside_file, &link).is_err() {
            return; // 无符号链接权限的环境跳过
        }
        let err = resolve_path(&root, "escape").unwrap_err();
        assert!(matches!(err, ToolError::PathEscape(_)));
    }

    #[cfg(windows)]
    fn try_symlink(target: &Path, link: &Path) -> std::io::Result<()> {
        std::os::windows::fs::symlink_file(target, link)
    }

    #[cfg(not(windows))]
    fn try_symlink(target: &Path, link: &Path) -> std::io::Result<()> {
        std::os::unix::fs::symlink(target, link)
    }
}
