package org.krost.unidrive.internxt.model

import kotlinx.serialization.json.Json
import org.krost.unidrive.UnidriveJson

// Unknown keys are ignored, and a null where the model has a default takes it: the server sends "not set" as an explicit
// null as often as it omits the key. Strict on purpose: a field whose null means something is nullable (a folder's
// parentId, a file's size), and a field without a default (uuid, token) fails the read.
internal val InternxtJson: Json = Json(from = UnidriveJson) { coerceInputValues = true }
