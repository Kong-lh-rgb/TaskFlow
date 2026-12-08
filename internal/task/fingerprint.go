package task

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
)

// createTaskFingerprint 是幂等比较使用的规范化请求。
// 字段顺序由结构体固定，与客户端 JSON 的字段顺序无关。
type createTaskFingerprint struct {
	Name        string `json:"name"`
	Description string `json:"description"`
}

// Fingerprint 计算创建任务参数的 SHA-256 指纹。
func Fingerprint(name, description string) string {
	// 结构体只包含字符串，Marshal 不会失败。
	payload, _ := json.Marshal(createTaskFingerprint{
		Name:        name,
		Description: description,
	})

	sum := sha256.Sum256(payload)
	return hex.EncodeToString(sum[:])
}
