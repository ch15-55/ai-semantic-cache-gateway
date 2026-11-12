package cache

import (
	"math/big"
	"regexp"
	"strings"
)

const (
	semanticRectangleShape = `(?:长方形|矩形)`
	semanticRectangleTask  = `(?:面积|周长|对角线(?:长度)?的平方|对角线平方)`
	semanticRectangleUnit  = `(?:平方(?:毫米|厘米|千米|米)|(?:mm|cm|km|m)(?:\^2|²|2)|` + semanticRelationLength + `)`
)

var (
	semanticRectangleDimensionRE = regexp.MustCompile(`(?:长|宽|边长|邻边|两(?:条)?边)(?:度)?(?:分别|各)?(?:为|是)?` + semanticRelationNumber)
	semanticRectanglePatterns    = []semanticRelationPattern{
		semanticTaskPattern(semanticRectangleShape+`(?:的)?两(?:条)?边分别为(?P<length>`+semanticRelationNumber+`)(?P<length_unit>`+semanticRelationLength+`)和(?P<width>`+semanticRelationNumber+`)(?P<width_unit>`+semanticRelationLength+`)[，,]请计算它的(?P<task>`+semanticRectangleTask+`)[（(](?P<result_unit>`+semanticRectangleUnit+`)[）)]`, "edge_binding", "unlabeled"),
		semanticTaskPattern(semanticRectangleShape+`(?:的)?两条邻边分别为(?P<length>`+semanticRelationNumber+`)(?P<length_unit>`+semanticRelationLength+`)和(?P<width>`+semanticRelationNumber+`)(?P<width_unit>`+semanticRelationLength+`)[，,]请计算它的(?P<task>`+semanticRectangleTask+`)[（(](?P<result_unit>`+semanticRectangleUnit+`)[）)]`, "edge_binding", "adjacent"),
		semanticTaskPattern(semanticRectangleShape + `长(?P<length>` + semanticRelationNumber + `)(?P<length_unit>` + semanticRelationLength + `)[、，,]宽(?P<width>` + semanticRelationNumber + `)(?P<width_unit>` + semanticRelationLength + `)[，,]求(?P<task>` + semanticRectangleTask + `)[，,]单位用(?P<result_unit>` + semanticRectangleUnit + `)`),
		semanticTaskPattern(`一个宽(?P<width>` + semanticRelationNumber + `)(?P<width_unit>` + semanticRelationLength + `)[、，,]长(?P<length>` + semanticRelationNumber + `)(?P<length_unit>` + semanticRelationLength + `)的` + semanticRectangleShape + `[，,](?P<task>` + semanticRectangleTask + `)是多少(?P<result_unit>` + semanticRectangleUnit + `)`),
		semanticTaskPattern(`已知` + semanticRectangleShape + `宽(?P<width>` + semanticRelationNumber + `)(?P<width_unit>` + semanticRelationLength + `)而长(?P<length>` + semanticRelationNumber + `)(?P<length_unit>` + semanticRelationLength + `)[，,](?P<task>` + semanticRectangleTask + `)应为多少(?P<result_unit>` + semanticRectangleUnit + `)`),
		semanticTaskPattern(`请给出(?P<task>` + semanticRectangleTask + `)的数值[，,]使用(?P<result_unit>` + semanticRectangleUnit + `)作单位[；;]图形为长(?P<length>` + semanticRelationNumber + `)(?P<length_unit>` + semanticRelationLength + `)[、，,]宽(?P<width>` + semanticRelationNumber + `)(?P<width_unit>` + semanticRelationLength + `)的` + semanticRectangleShape),
		semanticTaskPattern(`(?:已知)?(?:一个)?` + semanticRectangleShape + `的长为(?P<length>` + semanticRelationNumber + `)(?P<length_unit>` + semanticRelationLength + `)[，,]宽为(?P<width>` + semanticRelationNumber + `)(?P<width_unit>` + semanticRelationLength + `)[；;](?:请)?(?:计算|求)(?:其)?(?P<task>` + semanticRectangleTask + `)[，,]以(?P<result_unit>` + semanticRectangleUnit + `)为单位`),
		semanticTaskPattern(semanticRectangleShape + `的宽为(?P<width>` + semanticRelationNumber + `)(?P<width_unit>` + semanticRelationLength + `)[，,]长为(?P<length>` + semanticRelationNumber + `)(?P<length_unit>` + semanticRelationLength + `)[。；;](?:请)?(?:计算|求)(?:其)?(?P<task>` + semanticRectangleTask + `)[，,]以(?P<result_unit>` + semanticRectangleUnit + `)为单位`),
	}
)

func semanticRectangleTaskDetected(text string) bool {
	return semanticRelationHasAny(text, "长方形", "矩形") &&
		(semanticRectangleDimensionRE.MatchString(text) ||
			(semanticRelationHasAny(text, "面积", "周长", "对角线", "边长", "边长度") && semanticRelationHasAny(text, "求", "计算", "多少", "请给出")))
}

func semanticRectangleRelation(fields map[string]string) string {
	length, width := semanticRelationNumeric(fields["length"]), semanticRelationNumeric(fields["width"])
	lengthUnit, widthUnit := semanticLengthUnit(fields["length_unit"]), semanticLengthUnit(fields["width_unit"])
	if length == "" || width == "" || length == "0" || width == "0" || lengthUnit == "" || widthUnit == "" {
		return "?"
	}
	if fields["edge_binding"] == "unlabeled" && semanticRectanglePhysicalLength(length, lengthUnit).Cmp(semanticRectanglePhysicalLength(width, widthUnit)) == 0 {
		return "?" // Equal sides may be opposite; another dimension is unknown.
	}
	task, power := "", "2"
	switch fields["task"] {
	case "面积":
		task = "area"
	case "周长":
		task, power = "perimeter", "1"
	case "对角线长度的平方", "对角线的平方", "对角线平方":
		task = "diagonal_squared"
	default:
		return "?"
	}
	unit, unitPower := fields["result_unit"], "1"
	if strings.HasPrefix(unit, "平方") {
		unit, unitPower = strings.TrimPrefix(unit, "平方"), "2"
	} else {
		for _, suffix := range []string{"^2", "²", "2"} {
			if strings.HasSuffix(unit, suffix) {
				unit, unitPower = strings.TrimSuffix(unit, suffix), "2"
				break
			}
		}
	}
	unit = semanticLengthUnit(unit)
	if unit == "" || unitPower != power {
		return "?"
	}
	// Exactly these three quantities are symmetric in the two dimensions.
	// Sort pairs, not values and units independently; keep repeated dimensions.
	if length+"\x00"+lengthUnit > width+"\x00"+widthUnit {
		length, width, lengthUnit, widthUnit = width, length, widthUnit, lengthUnit
	}
	return semanticRelationSignature("rectangle", task, length, lengthUnit, width, widthUnit, unit, power)
}

func semanticRectanglePhysicalLength(number, unit string) *big.Rat {
	n, _ := new(big.Rat).SetString(number)
	factor := map[string]int64{"mm": 1, "cm": 10, "m": 1000, "km": 1000000}[unit]
	return n.Mul(n, big.NewRat(factor, 1))
}
