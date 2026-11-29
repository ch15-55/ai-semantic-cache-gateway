package cache

import (
	"regexp"
	"strings"
)

const (
	semanticLanguageCN = `(?:[中汉英日德法韩朝俄泰]|西班牙|葡萄牙|意大利|阿拉伯|越南|印地)[语文]|普通话`
	semanticLanguageEN = `chinese|mandarin|english|japanese|german|french|korean|russian|thai|spanish|portuguese|italian|arabic|vietnamese|hindi`
)

var (
	semanticOtherLanguageQuotes = regexp.MustCompile(`“[^”\r\n]*”|‘[^’\r\n]*’|"[^"\r\n]*"`)
	semanticTranslationWording  = regexp.MustCompile(`(?:用|以)\s*(` + semanticLanguageCN + `)\s*(?:怎么说|如何说|怎样说)`)
	semanticLanguagePatterns    = []*regexp.Regexp{
		regexp.MustCompile(`(?i)(?:译|翻|总结|概括|改写|写|输出|回答)\s*(?:成|为|作)\s*(` + semanticLanguageCN + `|\b(?:` + semanticLanguageEN + `)\b)`),
		semanticTranslationWording,
		regexp.MustCompile(`(?:用|以)\s*(` + semanticLanguageCN + `)\s*(?:说|讲|表达|翻译|回答|回复|答|写|总结|概括|输出|说明|解释|[。！？；,.!?;，]|$)`),
		regexp.MustCompile(`(?i)\b(?:translate|translation|say|write|render|answer|reply|respond|summari[sz]e|explain)\b[^.?!;\r\n]{0,120}?\b(?:to|into|in)\s+(` + semanticLanguageEN + `)\b(?:\s+please)?\s*(?:[.,!?;。！？；]|$)`),
	}
	semanticLanguageTags = map[string]string{
		"中": "zh", "汉": "zh", "普通话": "zh", "chinese": "zh", "mandarin": "zh",
		"英": "en", "english": "en", "日": "ja", "japanese": "ja",
		"德": "de", "german": "de", "法": "fr", "french": "fr",
		"韩": "ko", "朝": "ko", "korean": "ko", "俄": "ru", "russian": "ru",
		"泰": "th", "thai": "th", "西班牙": "es", "spanish": "es",
		"葡萄牙": "pt", "portuguese": "pt", "意大利": "it", "italian": "it",
		"阿拉伯": "ar", "arabic": "ar", "越南": "vi", "vietnamese": "vi",
		"印地": "hi", "hindi": "hi",
	}
)

// Only explicit output directives establish a language slot. Source text,
// bare language mentions and omitted targets remain for the equivalence judge.
func semanticOutputLanguage(text string) string {
	text = semanticOtherLanguageQuotes.ReplaceAllString(semanticQuotedEntityRE.ReplaceAllString(text, " "), " ")
	var target string
	for _, pattern := range semanticLanguagePatterns {
		for _, match := range pattern.FindAllStringSubmatch(text, -1) {
			tag := semanticLanguageTags[strings.TrimRight(strings.ToLower(match[1]), "语文")]
			if target != "" && target != tag {
				return ""
			}
			target = tag
		}
	}
	return target
}
