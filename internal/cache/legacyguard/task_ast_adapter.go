// 模块边界声明
// 职责 复用独立符号解析及规范化规则。
// 接口文档 docs/interfaces/legacyguard.md

package legacyguard

import (
	"math/big"

	"maas-smart-gateway/internal/cache/taskast"
)

func semanticLexicalFact(key, value string) string     { return taskast.CanonicalFact(key, value) }
func semanticRelationNumeric(value string) string      { return taskast.CanonicalNumber(value) }
func semanticLengthUnit(value string) string           { return taskast.LengthUnit(value) }
func semanticVolumeUnit(value string) string           { return taskast.VolumeUnit(value) }
func semanticV5Members(raw string) (string, int, bool) { return taskast.CanonicalMembers(raw) }
func semanticV5Color(value string) string              { return taskast.Color(value) }
func semanticTariffCanonicalUnit(unit string) string   { return taskast.TariffUnit(unit) }
func semanticAccountState(value string) string         { return taskast.AccountState(value) }
func semanticRectanglePhysicalLength(number, unit string) *big.Rat {
	return taskast.PhysicalLength(number, unit)
}

func semanticLexicalInteger(value string, max uint64) bool {
	return taskast.BoundedInteger(value, max)
}
