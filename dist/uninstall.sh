#!/usr/bin/env bash
#
# Universal Drive end-user uninstaller. Mirror of install.sh.
#
# Removes:
#   ~/.local/bin/unidrive
#   ~/.local/lib/unidrive/               (JARs)
#   ~/.config/systemd/user/universal-drive.service, universal-drive@.service, universal-drive-mount@.service
#   ~/.local/share/systemd/user/unidrive.service, unidrive@.service, unidrive-mount@.service (the old names' aliases)
#   ~/.config/systemd/user/unidrive.service, unidrive@.service, unidrive-mount@.service (from an install before the rename)
#   the enablement links of all of them (default.target.wants/ and the like)
#
# Keeps (remove manually if you want a full wipe):
#   ~/.config/unidrive/        (config + OAuth tokens)
#   ~/.local/share/unidrive/   (logs)
#
set -euo pipefail

SYSTEMD_DIR="${HOME}/.config/systemd/user"
SYSTEMD_ALIAS_DIR="${HOME}/.local/share/systemd/user"

echo "Uninstalling Universal Drive..."

# Stop and disable only the shipped units, under the current and the old names (single, per-profile and mount
# instances) if systemctl is around. A unit of the user's own is never touched, even when its name starts with
# the old product name: the match is the six shipped names exactly, no glob over the prefix.
SHIPPED_UNITS=(unidrive.service 'unidrive@*.service' 'unidrive-mount@*.service' universal-drive.service 'universal-drive@*.service' 'universal-drive-mount@*.service')
if command -v systemctl >/dev/null 2>&1; then
    while read -r unit _; do
        # shellcheck disable=SC2053  # the right side is a glob on purpose
        for shipped in "${SHIPPED_UNITS[@]}"; do
            if [[ "${unit}" == ${shipped} ]]; then
                systemctl --user stop "${unit}"
                echo "  Stopped ${unit}"
                break
            fi
        done
    done < <(systemctl --user list-units --state=active,activating,reloading --no-legend --plain "${SHIPPED_UNITS[@]}" 2>/dev/null || true)
    while read -r unit _; do
        # shellcheck disable=SC2053  # the right side is a glob on purpose
        for shipped in "${SHIPPED_UNITS[@]}"; do
            if [[ "${unit}" == ${shipped} ]]; then
                systemctl --user disable "${unit}"
                echo "  Disabled ${unit}"
                break
            fi
        done
    done < <(systemctl --user list-unit-files --state=enabled --no-legend --plain "${SHIPPED_UNITS[@]}" 2>/dev/null || true)
fi

# Enablement links systemctl left behind: template instances, links under an old name, or no systemctl at all
for link in "${SYSTEMD_DIR}"/*.wants/* "${SYSTEMD_DIR}"/*.requires/*; do
    [[ -L "${link}" ]] || continue
    case "$(basename "${link}")" in
        unidrive.service | unidrive@*.service | unidrive-mount@*.service | universal-drive.service | universal-drive@*.service | universal-drive-mount@*.service)
            rm -f "${link}"
            echo "  Removed ${link}"
            ;;
    esac
done

# Remove files
for unit in universal-drive.service universal-drive@.service universal-drive-mount@.service unidrive.service unidrive@.service unidrive-mount@.service; do
    rm -f "${SYSTEMD_DIR}/${unit}" "${SYSTEMD_ALIAS_DIR}/${unit}"
done
rm -f "${HOME}/.local/bin/unidrive"
rm -rf "${HOME}/.local/lib/unidrive"

if command -v systemctl >/dev/null 2>&1; then
    systemctl --user daemon-reload || true
fi

echo ""
echo "Removed:"
echo "  ~/.local/bin/unidrive"
echo "  ~/.local/lib/unidrive/"
echo "  ~/.config/systemd/user/universal-drive.service, universal-drive@.service, universal-drive-mount@.service"
echo "  ~/.local/share/systemd/user/unidrive.service, unidrive@.service, unidrive-mount@.service (aliases)"
echo ""
echo "Kept (remove manually if desired):"
echo "  ~/.config/unidrive/        (config + tokens)"
echo "  ~/.local/share/unidrive/   (logs)"
